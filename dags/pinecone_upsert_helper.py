"""Shared resilient Pinecone client and batch-upsert helpers for doc scrapers.

Prevents `PineconeTimeoutError: The write operation timed out` on slow/home
upload links (e.g., Raspberry Pi -> Pinecone us-east-1) by:
1. Increasing the Pinecone HTTP client timeout (default 120s instead of 30s).
2. Compacting float32 OpenAI embeddings to 7 decimal places (~45% smaller JSON).
3. Sizing batches by both vector count (default 25) and serialized JSON byte
   budget (default 750 KB, safely under Pinecone's 2 MB request limit).
4. Retrying transient/timeout errors with exponential backoff and automatically
   bisecting any batch that still times out.
"""

import json
import os
import time

from pinecone import Pinecone

DEFAULT_PINECONE_TIMEOUT = float(os.environ.get("PINECONE_TIMEOUT_SECONDS", "120"))
DEFAULT_MAX_VECTORS_PER_BATCH = int(os.environ.get("PINECONE_UPSERT_BATCH_SIZE", "25"))
DEFAULT_MAX_PAYLOAD_BYTES = int(os.environ.get("PINECONE_MAX_PAYLOAD_BYTES", "750000"))
DEFAULT_FLOAT_DECIMALS = 7


def create_pinecone_client(api_key=None, timeout=None):
    """Initialize a Pinecone client with a generous HTTP timeout."""
    key = api_key if api_key is not None else os.environ.get("PINECONE_API_KEY")
    effective_timeout = DEFAULT_PINECONE_TIMEOUT if timeout is None else float(timeout)
    try:
        return Pinecone(api_key=key, timeout=effective_timeout)
    except TypeError:
        return Pinecone(api_key=key)


def compact_vector(vector, decimals=DEFAULT_FLOAT_DECIMALS):
    """Return a copy of a vector dict with values rounded to float32-safe decimals."""
    values = vector.get("values")
    if values is None:
        return dict(vector)
    compacted = dict(vector)
    compacted["values"] = [round(float(v), decimals) for v in values]
    return compacted


def estimate_vector_json_bytes(vector):
    """Return exact UTF-8 byte length of a single vector serialized as compact JSON."""
    return len(json.dumps(vector, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def build_sized_batches(
    vectors,
    max_vectors=DEFAULT_MAX_VECTORS_PER_BATCH,
    max_payload_bytes=DEFAULT_MAX_PAYLOAD_BYTES,
    decimals=DEFAULT_FLOAT_DECIMALS,
):
    """Compact vectors and pack them into batches bounded by count and byte budget."""
    batches = []
    current_batch = []
    current_bytes = 32  # JSON wrapper overhead: {"vectors":[...]}

    for raw_vec in vectors:
        vec = compact_vector(raw_vec, decimals=decimals)
        vec_bytes = estimate_vector_json_bytes(vec) + 1  # comma separator

        if current_batch and (
            len(current_batch) >= max_vectors
            or current_bytes + vec_bytes > max_payload_bytes
        ):
            batches.append((current_batch, current_bytes))
            current_batch = []
            current_bytes = 32

        current_batch.append(vec)
        current_bytes += vec_bytes

    if current_batch:
        batches.append((current_batch, current_bytes))

    return batches


def _is_splittable_error(exc):
    """Return True if shrinking the batch can resolve this failure (timeout / payload size)."""
    if isinstance(exc, TimeoutError):
        return True
    name = type(exc).__name__.lower()
    msg = str(exc).lower()
    return any(
        token in name or token in msg
        for token in (
            "timeout",
            "timed out",
            "message size",
            "payload too large",
            "413",
            "broken pipe",
            "connection reset",
        )
    )


def _upsert_batch_with_retry(index, batch, label="", max_retries=3):
    """Upsert a single batch with retries and automatic halving on persistent timeout."""
    prefix = f"[{label}] " if label else ""
    last_exc = None

    for attempt in range(1, max_retries + 1):
        try:
            index.upsert(vectors=batch)
            return len(batch)
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                backoff = min(2 ** attempt, 16)
                print(
                    f"{prefix}Upsert attempt {attempt}/{max_retries} failed "
                    f"({len(batch)} vectors): {exc}. Retrying in {backoff}s..."
                )
                time.sleep(backoff)

    if len(batch) > 1 and _is_splittable_error(last_exc):
        mid = len(batch) // 2
        print(
            f"{prefix}Splitting batch of {len(batch)} vectors into "
            f"{mid} + {len(batch) - mid} after error: {last_exc}"
        )
        left = _upsert_batch_with_retry(index, batch[:mid], label=label, max_retries=max_retries)
        right = _upsert_batch_with_retry(index, batch[mid:], label=label, max_retries=max_retries)
        return left + right

    raise last_exc


def upsert_vectors_resilient(
    index,
    vectors,
    *,
    label="",
    max_vectors=DEFAULT_MAX_VECTORS_PER_BATCH,
    max_payload_bytes=DEFAULT_MAX_PAYLOAD_BYTES,
    max_retries=3,
    pause_seconds=0.3,
):
    """
    Upsert vectors to a Pinecone index using byte-budgeted batches, float
    compaction, retry with exponential backoff, and auto-bisect on timeout.

    Returns (total_upserted_vectors, set_of_upserted_urls).
    """
    if not vectors:
        return 0, set()

    batches = build_sized_batches(
        vectors,
        max_vectors=max_vectors,
        max_payload_bytes=max_payload_bytes,
    )
    prefix = f"[{label}] " if label else ""
    total_batches = len(batches)
    total_upserted = 0
    upserted_urls = set()

    for idx, (batch, approx_bytes) in enumerate(batches, start=1):
        started = time.monotonic()
        count = _upsert_batch_with_retry(
            index,
            batch,
            label=label,
            max_retries=max_retries,
        )
        elapsed = time.monotonic() - started
        total_upserted += count
        for vec in batch:
            url = (vec.get("metadata") or {}).get("url")
            if url:
                upserted_urls.add(url)
        print(
            f"{prefix}Upserted batch {idx}/{total_batches} "
            f"({len(batch)} vectors, ~{approx_bytes // 1024} KB) in {elapsed:.1f}s"
        )
        if idx < total_batches and pause_seconds > 0:
            time.sleep(pause_seconds)

    return total_upserted, upserted_urls
