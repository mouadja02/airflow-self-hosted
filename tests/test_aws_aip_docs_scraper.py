"""Unit tests for the AWS Generative AI Developer - Professional (AIP-C01) docs scraper DAG."""

import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import aws_aip_docs_scraper as scraper
import pinecone_upsert_helper as pc_helper


class ScopeAndConfigTests(unittest.TestCase):
    def test_dag_structure_and_dependencies(self):
        self.assertEqual(scraper.dag.dag_id, "aws_aip_docs_scraper")
        self.assertEqual(scraper.dag.schedule, "0 5 * * 0")
        task_ids = [t.task_id for t in scraper.dag.tasks]
        self.assertEqual(
            set(task_ids),
            {
                "fetch_service_sitemaps",
                "compute_delta_urls",
                "scrape_pages",
                "update_pinecone",
                "update_scraped_urls_variable",
            },
        )
        self.assertIn(
            "compute_delta_urls",
            scraper.dag.get_task("fetch_service_sitemaps").downstream_task_ids,
        )
        self.assertIn(
            "update_scraped_urls_variable",
            scraper.dag.get_task("update_pinecone").downstream_task_ids,
        )

    def test_core_tier1_genai_sources_are_included(self):
        required_tier1 = {
            "aip-exam-guide",
            "bedrock",
            "bedrock-agentcore",
            "nova",
            "wa-genai-lens",
            "wa-agentic-lens",
            "pg-rag-options",
            "pg-prompt-engineering",
            "pg-agentic-patterns",
            "pg-agentic-serverless",
            "pg-agentic-frameworks",
            "pg-sra-genai",
            "strands-agents",
            "agent-squad",
            "mcp-docs",
            "amazon-q-business",
            "amazon-q-developer",
        }
        for name in required_tier1:
            self.assertIn(name, scraper.AIP_SOURCES)
            self.assertEqual(scraper.AIP_SOURCES[name]["tier"], 1)

    def test_out_of_scope_services_are_excluded(self):
        out_of_scope = {
            "redshift",
            "amazon-mq",
            "batch",
            "elastic-beanstalk",
            "keyspaces",
            "qldb",
            "forecast",
            "fraud-detector",
            "polly",
            "translate",
            "direct-connect",
            "transit-gateway",
            "vpn",
            "snow-family",
            "pinpoint",
            "device-farm",
            "trusted-advisor",
            "proton",
            "license-manager",
            "health-dashboard",
            "budgets",
        }
        self.assertTrue(out_of_scope.isdisjoint(scraper.AIP_SOURCES.keys()))


class SitemapAndFilterTests(unittest.TestCase):
    def test_parse_sitemap_xml_handles_urlset_and_sitemapindex(self):
        urlset = b"""<?xml version="1.0" encoding="UTF-8"?>
        <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
          <url><loc>https://docs.aws.amazon.com/bedrock/latest/userguide/guardrails.html</loc></url>
          <url><loc>https://docs.aws.amazon.com/bedrock/latest/userguide/knowledge-base.html</loc></url>
        </urlset>"""
        urls, children = scraper.parse_sitemap_xml(urlset)
        self.assertEqual(len(urls), 2)
        self.assertEqual(children, [])

        index_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
          <sitemap><loc>https://strandsagents.com/sitemap-0.xml</loc></sitemap>
        </sitemapindex>"""
        urls, children = scraper.parse_sitemap_xml(index_xml)
        self.assertEqual(urls, [])
        self.assertEqual(children, ["https://strandsagents.com/sitemap-0.xml"])

        bad_urls, bad_children = scraper.parse_sitemap_xml(b"<not-valid-xml")
        self.assertEqual((bad_urls, bad_children), ([], []))

    def test_select_latest_mcp_urls_picks_newest_stable_date(self):
        urls = [
            "https://modelcontextprotocol.io/community/governance",
            "https://modelcontextprotocol.io/docs/draft/learn/architecture",
            "https://modelcontextprotocol.io/docs/2025-11-25/learn/architecture",
            "https://modelcontextprotocol.io/docs/2026-07-28/learn/architecture",
            "https://modelcontextprotocol.io/specification/2026-07-28/server/tools",
            "https://modelcontextprotocol.io/specification/2026-07-28/changelog",
            "https://modelcontextprotocol.io/specification/2026-07-28/deprecated",
        ]
        selected = scraper.select_latest_mcp_urls(urls)
        self.assertEqual(
            selected,
            [
                "https://modelcontextprotocol.io/docs/2026-07-28/learn/architecture",
                "https://modelcontextprotocol.io/specification/2026-07-28/server/tools",
            ],
        )

    def test_extract_url_slug_ignores_guide_prefix_and_html_extension(self):
        sitemap = "https://docs.aws.amazon.com/neptune/latest/userguide/sitemap.xml"
        slug = scraper.extract_url_slug(
            "https://docs.aws.amazon.com/neptune/latest/userguide/sparql-syntax.html",
            sitemap,
        )
        self.assertEqual(slug, "sparql-syntax")
        self.assertNotIn("html", slug)
        self.assertNotIn("neptune", slug)

    def test_filter_source_urls_respects_modes_and_skips(self):
        cfg = {
            "tier": 1,
            "category": "core-genai",
            "domains": ["D1"],
            "sitemap": "https://docs.aws.amazon.com/bedrock/latest/userguide/sitemap.xml",
            "filter_mode": "all",
            "skip_patterns": ["/model-card-"],
        }
        raw = [
            "https://docs.aws.amazon.com/bedrock/latest/userguide/knowledge-base.html",
            "https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-ai21-jamba.html",
            "https://docs.aws.amazon.com/bedrock/latest/userguide/doc-history.html",
            "https://docs.aws.amazon.com/bedrock/latest/userguide/knowledge-base.html",
        ]
        filtered = scraper.filter_source_urls("bedrock", raw, cfg)
        self.assertEqual([item["url"] for item in filtered], [raw[0]])

        prefix_cfg = scraper.AIP_SOURCES["kiro"]
        kiro_raw = [
            "https://kiro.dev/fr/docs/getting-started/",
            "https://kiro.dev/changelog/ide/",
            "https://kiro.dev/docs/steering/",
        ]
        kiro_filtered = scraper.filter_source_urls("kiro", kiro_raw, prefix_cfg)
        self.assertEqual([item["url"] for item in kiro_filtered], ["https://kiro.dev/docs/steering/"])

    def test_sort_urls_by_priority_puts_tier1_before_tier2_and_tier3(self):
        entries = [
            {"url": "https://example.com/iam", "service": "iam", "tier": 3},
            {"url": "https://example.com/os", "service": "opensearch", "tier": 2},
            {"url": "https://example.com/br", "service": "bedrock", "tier": 1},
            {"url": "https://example.com/guide", "service": "aip-exam-guide", "tier": 1},
        ]
        ordered = scraper.sort_urls_by_priority(entries)
        self.assertEqual(
            [e["service"] for e in ordered],
            ["aip-exam-guide", "bedrock", "opensearch", "iam"],
        )


class ExtractionAndChunkingTests(unittest.TestCase):
    def test_chunk_section_text_splits_long_content_with_overlap(self):
        short_text = "Amazon Bedrock Guardrails evaluate inputs and outputs."
        self.assertEqual(scraper.chunk_section_text(short_text, max_chars=200), [short_text])

        para = "Bedrock Knowledge Bases automate chunking, embedding, and retrieval. " * 20
        long_text = f"{para}\n\n{para}\n\n{para}"
        chunks = scraper.chunk_section_text(long_text, max_chars=1200, overlap_chars=150)
        self.assertGreater(len(chunks), 2)
        for chunk in chunks:
            self.assertLessEqual(len(chunk), 1200)
        # Ensure end of original content was not silently dropped
        self.assertIn("retrieval.", chunks[-1])

    def test_extract_page_sections_cleans_html_and_builds_chunks(self):
        html = b"""
        <html>
          <head><title>Bedrock Guardrails - Amazon Web Services</title></head>
          <body>
            <nav>Navigation links should be removed</nav>
            <div id="main-col-body">
              <h1>Amazon Bedrock Guardrails - Amazon Web Services</h1>
              <p>Amazon Bedrock Guardrails provide configurable safeguards for foundation models across inputs and outputs.</p>
              <h2>Contextual Grounding</h2>
              <p>Contextual grounding checks verify that generated answers are supported by retrieved source documents.</p>
              <ul>
                <li><p>Grounding score evaluates factual alignment with the reference source.</p></li>
                <li><p>Relevance score verifies the answer addresses the user query.</p></li>
              </ul>
            </div>
            <footer>Footer boilerplate</footer>
          </body>
        </html>
        """
        url_info = {
            "url": "https://docs.aws.amazon.com/bedrock/latest/userguide/guardrails.html",
            "service": "bedrock",
            "tier": 1,
            "category": "core-genai",
            "domains": ["D3"],
        }
        page = scraper.extract_page_sections(html, url_info)
        self.assertEqual(page["title"], "Amazon Bedrock Guardrails")
        self.assertEqual(len(page["sections"]), 2)
        self.assertNotIn("Navigation links", page["sections"][0]["content"])

        chunks = scraper.build_document_chunks([page])
        self.assertEqual(len(chunks), 2)
        meta = chunks[0]["metadata"]
        self.assertEqual(meta["exam"], "AIP-C01")
        self.assertEqual(meta["service"], "bedrock")
        self.assertEqual(meta["tier"], 1)
        self.assertEqual(meta["domains"], ["D3"])
        self.assertIn("Contextual Grounding", chunks[1]["text"])


class PipelineTaskTests(unittest.TestCase):
    @patch.object(scraper, "Variable")
    def test_compute_delta_urls_filters_existing_and_caps_in_priority_order(self, mock_var):
        mock_var.get.return_value = {"https://example.com/seen": {"scraped_at": "2026-01-01"}}
        ti = MagicMock()
        ti.xcom_pull.return_value = [
            {"url": "https://example.com/seen", "service": "bedrock", "tier": 1},
            {"url": "https://example.com/iam", "service": "iam", "tier": 3},
            {"url": "https://example.com/ac", "service": "bedrock-agentcore", "tier": 1},
            {"url": "https://example.com/os", "service": "opensearch", "tier": 2},
        ]
        count = scraper.compute_delta_urls(
            task_instance=ti,
            dag_run=SimpleNamespace(conf={"max_urls": 2}),
        )
        self.assertEqual(count, 2)
        pushed = ti.xcom_push.call_args.kwargs["value"]
        self.assertEqual([u["service"] for u in pushed], ["bedrock-agentcore", "opensearch"])

    @patch.object(scraper.time, "sleep")
    @patch.object(scraper, "get_openai_client")
    @patch.object(scraper, "get_pinecone_client")
    def test_update_pinecone_and_variable_persist_only_indexed_and_cleanup(
        self, mock_pc_fn, mock_oai_fn, _mock_sleep
    ):
        with tempfile.TemporaryDirectory() as tmpdir:
            staging = Path(tmpdir) / "batch.json"
            pages = [
                {
                    "url": "https://docs.aws.amazon.com/bedrock/latest/userguide/guardrails.html",
                    "service": "bedrock",
                    "tier": 1,
                    "category": "core-genai",
                    "domains": ["D3"],
                    "title": "Guardrails",
                    "scraped_at": "2026-05-01T00:00:00",
                    "sections": [
                        {
                            "heading": "Overview",
                            "content": "Amazon Bedrock Guardrails filter harmful inputs and outputs and detect PII reliably.",
                        }
                    ],
                }
            ]
            staging.write_text(json.dumps(pages), encoding="utf-8")

            mock_pc = MagicMock()
            mock_pc.list_indexes.return_value = []
            mock_index = MagicMock()
            mock_pc.Index.return_value = mock_index
            mock_pc_fn.return_value = mock_pc

            mock_oai = MagicMock()
            mock_oai.embeddings.create.return_value = SimpleNamespace(
                data=[SimpleNamespace(embedding=[0.01] * scraper.EMBEDDING_DIMENSION)]
            )
            mock_oai_fn.return_value = mock_oai

            ti_upsert = MagicMock()
            ti_upsert.xcom_pull.return_value = str(staging)
            upserted = scraper.update_pinecone(task_instance=ti_upsert)

            self.assertEqual(upserted, 1)
            mock_pc.create_index.assert_called_once()
            mock_index.upsert.assert_called_once()
            indexed_pages = ti_upsert.xcom_push.call_args.kwargs["value"]
            self.assertEqual(len(indexed_pages), 1)

            with patch.object(scraper, "Variable") as mock_var:
                mock_var.get.return_value = {}
                ti_var = MagicMock()
                ti_var.xcom_pull.side_effect = [indexed_pages, str(staging)]
                total = scraper.update_scraped_urls_variable(task_instance=ti_var)

                self.assertEqual(total, 1)
                mock_var.set.assert_called_once()
                saved_registry = mock_var.set.call_args.args[1]
                self.assertIn(pages[0]["url"], saved_registry)
                self.assertFalse(staging.exists())


class PineconeResilientUpsertTests(unittest.TestCase):
    def test_compact_vector_and_byte_budgeted_batching(self):
        vec = {
            "id": "v1",
            "values": [0.1234567890123456] * 1536,
            "metadata": {"url": "https://example.com/a", "text": "x" * 2000},
        }
        compacted = pc_helper.compact_vector(vec)
        self.assertEqual(compacted["values"][0], 0.1234568)
        raw_bytes = pc_helper.estimate_vector_json_bytes(vec)
        compact_bytes = pc_helper.estimate_vector_json_bytes(compacted)
        self.assertLess(compact_bytes, raw_bytes * 0.65)

        vectors = [dict(vec, id=f"v{i}") for i in range(60)]
        batches = pc_helper.build_sized_batches(
            vectors,
            max_vectors=25,
            max_payload_bytes=300_000,
        )
        self.assertGreater(len(batches), 2)
        self.assertEqual(sum(len(b) for b, _ in batches), 60)
        for batch, payload_bytes in batches:
            self.assertLessEqual(len(batch), 25)
            self.assertLessEqual(payload_bytes, 300_000)

    @patch.object(pc_helper.time, "sleep")
    def test_upsert_splits_batch_on_persistent_timeout(self, _mock_sleep):
        seen_sizes = []

        class FlakyIndex:
            def upsert(self, vectors):
                seen_sizes.append(len(vectors))
                if len(vectors) > 2:
                    raise TimeoutError("The write operation timed out")

        vectors = [
            {"id": f"id-{i}", "values": [0.1, 0.2], "metadata": {"url": f"https://example.com/{i}"}}
            for i in range(4)
        ]
        count, urls = pc_helper.upsert_vectors_resilient(
            FlakyIndex(),
            vectors,
            max_vectors=4,
            max_retries=2,
            pause_seconds=0,
        )
        self.assertEqual(count, 4)
        self.assertEqual(len(urls), 4)
        # 2 retries at size 4, then bisected into 2 + 2
        self.assertEqual(seen_sizes, [4, 4, 2, 2])

    @patch.object(pc_helper, "Pinecone")
    def test_create_pinecone_client_passes_extended_timeout(self, mock_pinecone):
        pc_helper.create_pinecone_client(api_key="test-key", timeout=120.0)
        mock_pinecone.assert_called_once_with(api_key="test-key", timeout=120.0)


if __name__ == "__main__":
    unittest.main()
