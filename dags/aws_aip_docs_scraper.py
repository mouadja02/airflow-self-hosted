"""
Airflow DAG: AWS Generative AI Developer - Professional (AIP-C01) Documentation Scraper
Runs weekly in Delta Mode to collect, chunk, embed, and upsert official AWS and
open-source framework documentation into Pinecone for AIP-C01 certification RAG.

Aligned with the official AWS Certified Generative AI Developer - Professional (AIP-C01)
Exam Guide:
- Domain 1: Foundation Model Integration, Data Management, and Compliance (31%)
- Domain 2: Implementation and Integration (26%)
- Domain 3: AI Safety, Security, and Governance (20%)
- Domain 4: Operational Efficiency and Optimization for GenAI Applications (12%)
- Domain 5: Testing, Validation, and Troubleshooting (11%)

Sources are organized into 3 exam-priority tiers so high-yield GenAI content
(Bedrock, AgentCore, Nova, Well-Architected GenAI/Agentic Lenses, Prescriptive
Guidance, Strands Agents, Agent Squad, MCP, Amazon Q) is always indexed first,
while supporting AWS services are filtered tightly to AIP-C01 exam scope and all
out-of-scope services are excluded.
"""

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import time
import xml.etree.ElementTree as ET

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sdk import Variable
from bs4 import BeautifulSoup
from openai import OpenAI
from pinecone import Pinecone, ServerlessSpec
import requests

# ---------------------------------------------------------------------------
# DAG configuration
# ---------------------------------------------------------------------------
default_args = {
    "owner": "dataops",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 0,
}

dag = DAG(
    "aws_aip_docs_scraper",
    default_args=default_args,
    description=(
        "Scrape AWS Generative AI Developer - Professional (AIP-C01) "
        "documentation and update Pinecone (Delta mode, tier-prioritized)"
    ),
    schedule="0 5 * * 0",  # Every Sunday at 05:00 UTC (offset from SF @02, SAA @03, dbt/IICS @04)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["aws", "aip-c01", "genai", "bedrock", "scraping", "pinecone", "certification"],
)

AIRFLOW_VARIABLE_NAME = "aws_aip_scraped_urls"
DEFAULT_PINECONE_INDEX = "aws-aip-docs"
DEFAULT_EMBEDDING_MODEL = "text-embedding-ada-002"
EMBEDDING_DIMENSION = 1536
DEFAULT_MAX_URLS_PER_RUN = 500
MAX_CHUNK_CHARS = 2600
CHUNK_OVERLAP_CHARS = 250
MAX_METADATA_TEXT_CHARS = 3500
EMBEDDING_BATCH_SIZE = 32
PINECONE_UPSERT_BATCH_SIZE = 100
STAGING_DIR = os.environ.get("AWS_AIP_STAGING_DIR", "/opt/airflow/logs/aws_aip_staging")

# Global skip patterns to exclude noisy / non-exam-useful pages
GLOBAL_SKIP_PATTERNS = [
    "/release-notes/",
    "/api-reference/",
    "/apireference/",
    "/cli/",
    "/changelog/",
    "/whats-new/",
    "/doc-history",
    "/document-history",
    "document-history.html",
    "doc-history.html",
    "/fr/",
    "/ja/",
    "/zh/",
    "/ko/",
    "/de/",
    "/es/",
    "/pt/",
    "/it/",
]

# ---------------------------------------------------------------------------
# AIP-C01 Topic Filters by Service Category
# ---------------------------------------------------------------------------
GENAI_CORE_TOPICS = [
    "bedrock", "foundation-model", "knowledge-base", "guardrail", "agent",
    "prompt", "flow", "evaluation", "eval", "rag", "retriev", "vector",
    "embed", "chunk", "rerank", "grounding", "hallucinat", "converse",
    "invoke", "stream", "provisioned", "batch", "cross-region", "inference",
    "routing", "caching", "cache", "fine-tun", "custom", "import", "lora",
    "data-automation", "multimodal", "invocation-log", "trace", "tracing",
    "security", "iam", "kms", "privatelink", "vpc", "pii", "redact", "mask",
    "compliance", "governance", "responsible", "safety", "quota", "limit",
    "throttl", "monitor", "cloudwatch", "metric", "cost", "pricing",
    "latency", "troubleshoot", "error", "getting-started", "overview",
    "what-is", "how-it-works", "best-practice", "architecture", "concept",
    "mcp", "tool", "memory", "gateway", "identity", "runtime", "observability",
    "code-interpreter", "browser", "session", "multi-agent", "supervisor",
    "orchestrat", "action-group", "return-of-control", "openapi",
]

Q_TOPICS = [
    "what-is", "overview", "getting-started", "concept", "architecture",
    "connector", "data-source", "sync", "guardrail", "admin-control",
    "access-control", "acl", "permission", "iam", "identity-center", "sso",
    "security", "encryption", "kms", "privatelink", "vpc", "plugin", "app",
    "creator", "customiz", "workspace", "code", "agent", "transform",
    "chat", "retriev", "index", "monitor", "cloudwatch", "cloudtrail",
    "quota", "limit", "troubleshoot", "best-practice", "webcrawler", "s3",
]

SAGEMAKER_AIP_TOPICS = [
    "jumpstart", "clarify", "model-registry", "data-wrangler", "ground-truth",
    "groundtruth", "sms-", "model-monitor", "neo", "processing", "model-card",
    "a2i", "augmented-ai", "human-review", "human-loop", "inference",
    "endpoint", "multi-model", "serverless-inference", "async-inference",
    "inference-component", "lora", "peft", "fine-tun", "foundation-model",
    "llm", "generative", "bedrock", "hyperpod", "unified-studio", "deploy",
    "autoscal", "auto-scaling", "security", "kms", "vpc", "privatelink",
    "iam", "monitor", "cloudwatch", "pipeline", "experiment", "bias",
    "explainability", "drift", "guardrail", "batch-transform",
]

AI_SERVICE_TOPICS = [
    "what-is", "how-it-works", "overview", "getting-started", "concept",
    "pii", "redact", "entity", "entities", "sentiment", "intent", "detect",
    "extract", "document", "table", "form", "query", "queries", "analyze",
    "stream", "partial", "transcrib", "moderation", "label", "a2i",
    "human-review", "index", "data-source", "semantic", "hybrid", "retriev",
    "rag", "bedrock", "bot", "fulfillment", "lambda", "connect", "security",
    "iam", "kms", "vpc", "privatelink", "async", "batch", "quota", "limit",
    "monitor", "cloudwatch", "best-practice", "troubleshoot",
]

VECTOR_DB_TOPICS = [
    "vector", "knn", "k-nn", "hnsw", "ivf", "neural", "semantic", "hybrid",
    "pgvector", "embedding", "bedrock", "knowledge-base", "graphrag",
    "graph-rag", "serverless", "shard", "index", "rerank",
    "stream", "dynamodb-stream", "on-demand", "ttl", "session", "cache",
    "caching", "valkey", "redis", "machine-learning", "sagemaker", "comprehend",
    "security", "encryption", "kms", "vpc", "privatelink", "iam",
    "autoscal", "scaling", "performance", "monitor", "cloudwatch",
    "backup", "multi-az", "global", "what-is", "overview", "best-practice",
]

STORAGE_DATA_TOPICS = [
    "s3-vector", "vector", "intelligent-tiering", "lifecycle", "replication",
    "crr", "metadata", "object-tag", "event-notification", "encryption",
    "kms", "bucket-policy", "access-point", "privatelink", "vpc", "security",
    "data-quality", "catalog", "lineage", "crawler", "etl", "schema",
    "lake-formation", "lf-tag", "column", "cell", "cross-account", "grant",
    "permission", "stream", "consumer", "producer", "firehose", "kafka",
    "serverless", "spark", "federat", "query", "partition", "datasync",
    "transfer", "efs", "access-control", "monitor", "cloudwatch",
    "what-is", "overview", "best-practice",
]

ORCHESTRATION_COMPUTE_TOPICS = [
    "bedrock", "sagemaker", "step-function", "standard", "express",
    "callback", "wait", "task-token", "circuit", "retry", "catch", "error",
    "error-handling", "distributed-map", "map", "parallel", "payload",
    "choice", "workflow", "response-stream", "streaming", "websocket",
    "chunked", "timeout", "concurrency", "provisioned", "throttl", "rate",
    "usage-plan", "authorizer", "canary", "request-validation", "caching",
    "edge", "lambda-edge", "feature-flag", "configuration", "deployment",
    "rollback", "event-bus", "rule", "pipe", "dlq", "dead-letter", "fifo",
    "visibility", "subscription", "filter", "connector", "gpu", "inferentia",
    "trainium", "accelerated", "fargate", "task-definition", "autoscal",
    "scaling", "container", "ebs", "volume", "outpost", "wavelength",
    "security", "iam", "vpc", "privatelink", "observability", "xray",
    "x-ray", "monitor", "cloudwatch", "what-is", "overview", "best-practice",
]

DEVTOOLS_CICD_TOPICS = [
    "welcome", "getting-started", "canary", "blue-green", "rollback",
    "approval", "test", "artifact", "construct", "template", "buildspec",
    "appspec", "stage", "action", "drift", "changeset", "trace", "segment",
    "subsegment", "sampling", "service-map", "annotation", "bedrock",
    "genai", "generative-ai", "security", "iam", "best-practice",
    "what-is", "overview", "concept",
]

SECURITY_NET_GOV_TOPICS = [
    "bedrock", "sagemaker", "policy", "condition", "role", "access-analyzer",
    "least-privilege", "federat", "sso", "identity-center", "permission-set",
    "kms", "key-policy", "cmk", "envelope", "encrypt", "decrypt", "data-key",
    "secret", "rotation", "pii", "sensitive-data", "discovery", "macie",
    "user-pool", "identity-pool", "jwt", "oauth", "cognito", "waf",
    "rate-based", "rule", "managed-rule", "vpc-endpoint", "interface-endpoint",
    "gateway-endpoint", "privatelink", "endpoint-policy", "security-group",
    "subnet", "cloudfront", "oac", "signed", "edge", "cache", "alb", "nlb",
    "target-group", "health-check", "global-accelerator", "routing",
    "failover", "cloudwatch", "metric", "alarm", "anomaly", "logs-insights",
    "synthetics", "canary", "dashboard", "cloudtrail", "trail", "event",
    "data-event", "audit", "cost-explorer", "cost-anomaly", "tag",
    "parameter-store", "ssm", "appconfig", "service-catalog", "portfolio",
    "grafana", "chatbot", "notification", "well-architected", "lens",
    "what-is", "overview", "best-practice",
]

CONNECT_AI_TOPICS = [
    "what-is", "overview", "bedrock", "amazon-q", "q-in-connect",
    "contact-lens", "lex", "transcribe", "generative", "ai-agent", "assistant",
    "knowledge", "guardrail", "summary", "sentiment", "redact", "pii",
    "stream", "lambda", "security",
]

QUICK_AI_TOPICS = [
    "what-is", "overview", "generative", "q-in-quicksight", "amazon-q",
    "topic", "stories", "executive-summary", "scenario", "natural-language",
    "bedrock", "agent", "embed", "security", "iam", "rls", "row-level",
    "column-level", "spice",
]

# ---------------------------------------------------------------------------
# Curated Seed URLs for sources without a standard sitemap or sparse sitemaps
# ---------------------------------------------------------------------------
CURATED_SEEDS = {
    "agent-squad": [
        "https://2fastlabs.github.io/agent-squad/general/introduction",
        "https://2fastlabs.github.io/agent-squad/general/how-it-works",
        "https://2fastlabs.github.io/agent-squad/general/quickstart",
        "https://2fastlabs.github.io/agent-squad/general/faq",
        "https://2fastlabs.github.io/agent-squad/orchestrator/overview",
        "https://2fastlabs.github.io/agent-squad/classifiers/overview",
        "https://2fastlabs.github.io/agent-squad/classifiers/built-in/bedrock-classifier",
        "https://2fastlabs.github.io/agent-squad/classifiers/built-in/anthropic-classifier",
        "https://2fastlabs.github.io/agent-squad/classifiers/custom-classifier",
        "https://2fastlabs.github.io/agent-squad/agents/overview",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/supervisor-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/bedrock-llm-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/amazon-bedrock-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/lex-bot-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/lambda-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/chain-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/grounded-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/comprehend-filter-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/bedrock-inline-agent",
        "https://2fastlabs.github.io/agent-squad/agents/built-in/bedrock-flows-agent",
        "https://2fastlabs.github.io/agent-squad/agents/custom-agents",
        "https://2fastlabs.github.io/agent-squad/agents/tools",
        "https://2fastlabs.github.io/agent-squad/agents/mcp-tool-provider",
        "https://2fastlabs.github.io/agent-squad/storage/overview",
        "https://2fastlabs.github.io/agent-squad/storage/in-memory",
        "https://2fastlabs.github.io/agent-squad/storage/dynamodb",
        "https://2fastlabs.github.io/agent-squad/storage/sql",
        "https://2fastlabs.github.io/agent-squad/storage/summarizing",
        "https://2fastlabs.github.io/agent-squad/retrievers/overview",
        "https://2fastlabs.github.io/agent-squad/retrievers/built-in/bedrock-kb-retriever",
        "https://2fastlabs.github.io/agent-squad/retrievers/custom-retriever",
        "https://2fastlabs.github.io/agent-squad/cookbook/lambda/aws-lambda-python",
        "https://2fastlabs.github.io/agent-squad/cookbook/patterns/cost-efficient",
        "https://2fastlabs.github.io/agent-squad/cookbook/monitoring/agent-overlap",
        "https://2fastlabs.github.io/agent-squad/cookbook/monitoring/logging",
        "https://2fastlabs.github.io/agent-squad/cookbook/monitoring/observability",
    ],
    "sagemaker-unified-studio": [
        "https://docs.aws.amazon.com/sagemaker-unified-studio/latest/userguide/what-is-sagemaker-unified-studio.html",
        "https://docs.aws.amazon.com/sagemaker-unified-studio/latest/userguide/sagemaker-data-agent.html",
    ],
}

# ---------------------------------------------------------------------------
# AIP-C01 Documentation Sources (Ordered by Exam Priority)
#
# Each entry defines:
#   tier        : 1 (Core GenAI & Exam Guides), 2 (AI Services, Vector Stores,
#                 Orchestration), 3 (Supporting AWS Infra, Security, Governance)
#   category    : logical category for Pinecone metadata filtering
#   domains     : AIP-C01 exam domains primarily covered (D1..D5)
#   sitemap     : XML sitemap URL (or None for curated seed-only sources)
#   filter_mode :
#       "all"        -> include all pages except global/custom skip patterns
#       "prefix"     -> include URLs matching any string in include_prefixes
#       "mcp_latest" -> select only the latest dated /docs/<date>/ & /specification/<date>/
#       "topics"     -> include URLs matching any keyword in topics
# ---------------------------------------------------------------------------
AIP_SOURCES = {
    # =========================================================================
    # TIER 1: Core GenAI Services, Official Exam Guide, Lenses, Prescriptive
    #         Guidance & Agentic Frameworks (indexed FIRST)
    # =========================================================================
    "aip-exam-guide": {
        "tier": 1,
        "category": "exam-guide",
        "domains": ["D1", "D2", "D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/aws-certification/latest/ai-professional-01/sitemap.xml",
        "filter_mode": "all",
    },
    "wa-genai-lens": {
        "tier": 1,
        "category": "architecture-guidance",
        "domains": ["D1", "D2", "D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/sitemap.xml",
        "filter_mode": "all",
    },
    "wa-agentic-lens": {
        "tier": 1,
        "category": "architecture-guidance",
        "domains": ["D2", "D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/wellarchitected/latest/agentic-ai-lens/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-rag-options": {
        "tier": 1,
        "category": "architecture-guidance",
        "domains": ["D1", "D4"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/retrieval-augmented-generation-options/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-prompt-engineering": {
        "tier": 1,
        "category": "architecture-guidance",
        "domains": ["D1", "D5"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/llm-prompt-engineering-best-practices/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-agentic-patterns": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/agentic-ai-patterns/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-agentic-serverless": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D2", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/agentic-ai-serverless/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-agentic-frameworks": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D2"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/agentic-ai-frameworks/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-sra-genai": {
        "tier": 1,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/security-reference-architecture-generative-ai/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-inference-best-practices": {
        "tier": 1,
        "category": "core-genai",
        "domains": ["D1", "D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/gen-ai-inference-architecture-and-best-practices-on-aws/sitemap.xml",
        "filter_mode": "all",
    },
    "pg-enterprise-genai": {
        "tier": 1,
        "category": "architecture-guidance",
        "domains": ["D1", "D2", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/prescriptive-guidance/latest/strategy-enterprise-ready-gen-ai-platform/sitemap.xml",
        "filter_mode": "all",
    },
    "bedrock": {
        "tier": 1,
        "category": "core-genai",
        "domains": ["D1", "D2", "D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/bedrock/latest/userguide/sitemap.xml",
        "filter_mode": "all",
        # Skip repetitive per-model boilerplate cards while retaining summary model-cards & all Bedrock features
        "skip_patterns": ["/model-card-"],
    },
    "bedrock-agentcore": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D2", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/sitemap.xml",
        "filter_mode": "all",
    },
    "nova": {
        "tier": 1,
        "category": "core-genai",
        "domains": ["D1", "D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/nova/latest/userguide/sitemap.xml",
        "filter_mode": "all",
    },
    "strands-agents": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D2", "D5"],
        "sitemap": "https://strandsagents.com/sitemap-0.xml",
        "filter_mode": "prefix",
        "include_prefixes": [
            "https://strandsagents.com/docs/user-guide/",
            "https://strandsagents.com/docs/integrations/",
        ],
    },
    "agent-squad": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D2"],
        "sitemap": None,
        "filter_mode": "all",
    },
    "mcp-docs": {
        "tier": 1,
        "category": "agentic-ai",
        "domains": ["D1", "D2"],
        "sitemap": "https://modelcontextprotocol.io/sitemap.xml",
        "filter_mode": "mcp_latest",
    },
    "amazon-q-business": {
        "tier": 1,
        "category": "core-genai",
        "domains": ["D1", "D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/amazonq/latest/qbusiness-ug/sitemap.xml",
        "filter_mode": "topics",
        "topics": Q_TOPICS,
    },
    "amazon-q-developer": {
        "tier": 1,
        "category": "core-genai",
        "domains": ["D2", "D3", "D5"],
        "sitemap": "https://docs.aws.amazon.com/amazonq/latest/qdeveloper-ug/sitemap.xml",
        "filter_mode": "topics",
        "topics": Q_TOPICS,
    },

    # =========================================================================
    # TIER 2: Vector Stores, AI/ML Services, GenAI Orchestration & DevTools
    # =========================================================================
    "opensearch": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/opensearch-service/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": VECTOR_DB_TOPICS,
    },
    "neptune-analytics": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1"],
        "sitemap": "https://docs.aws.amazon.com/neptune-analytics/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": VECTOR_DB_TOPICS,
    },
    "neptune": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1"],
        "sitemap": "https://docs.aws.amazon.com/neptune/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["intro", "vector", "graphrag", "bedrock", "machine-learning", "neptune-ml", "analytics", "security", "iam", "kms", "overview", "what-is"],
    },
    "aurora": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["pgvector", "vector", "bedrock", "machine-learning", "comprehend", "sagemaker", "serverless", "postgresql-extensions", "security", "iam", "kms"],
    },
    "rds": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1"],
        "sitemap": "https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["pgvector", "vector", "bedrock", "postgresql-extensions", "s3-import", "iam-auth", "encryption", "kms"],
    },
    "dynamodb": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1", "D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["stream", "on-demand", "ttl", "encryption", "kms", "privatelink", "vpc", "iam", "global-table", "capacity", "throttl", "best-practice"],
    },
    "elasticache": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["vector", "valkey", "serverless", "caching", "encryption", "auth", "iam", "privatelink", "best-practice"],
    },
    "documentdb": {
        "tier": 2,
        "category": "vector-stores",
        "domains": ["D1"],
        "sitemap": "https://docs.aws.amazon.com/documentdb/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["vector", "index", "encryption", "kms", "security", "scaling", "what-is"],
    },
    "s3": {
        "tier": 2,
        "category": "storage-data",
        "domains": ["D1", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AmazonS3/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": [
            "s3-vector", "vector", "intelligent-tiering", "lifecycle",
            "replication", "object-metadata", "notification", "event",
            "encryption", "kms", "bucket-policy", "privatelink", "vpc",
            "access-control", "macie", "presigned", "versioning",
        ],
    },
    "sagemaker": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D2", "D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/sagemaker/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": SAGEMAKER_AIP_TOPICS,
    },
    "sagemaker-unified-studio": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/sagemaker-unified-studio/latest/adminguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "concept", "domain", "project", "blueprint", "bedrock", "genai", "data-agent", "security", "iam", "identity-center", "vpc", "kms"],
    },
    "comprehend": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D3"],
        "sitemap": "https://docs.aws.amazon.com/comprehend/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": AI_SERVICE_TOPICS,
    },
    "textract": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/textract/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": AI_SERVICE_TOPICS,
    },
    "transcribe": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/transcribe/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": AI_SERVICE_TOPICS,
    },
    "kendra": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1"],
        "sitemap": "https://docs.aws.amazon.com/kendra/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": AI_SERVICE_TOPICS,
    },
    "lex": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/lexv2/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": AI_SERVICE_TOPICS,
    },
    "rekognition": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D3"],
        "sitemap": "https://docs.aws.amazon.com/rekognition/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": AI_SERVICE_TOPICS,
    },
    "quick-suite": {
        "tier": 2,
        "category": "ml-services",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/quicksuite/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": QUICK_AI_TOPICS,
    },
    "step-functions": {
        "tier": 2,
        "category": "orchestration",
        "domains": ["D1", "D2", "D3", "D5"],
        "sitemap": "https://docs.aws.amazon.com/step-functions/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ORCHESTRATION_COMPUTE_TOPICS,
    },
    "lambda": {
        "tier": 2,
        "category": "orchestration",
        "domains": ["D1", "D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/lambda/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": [
            "response-stream", "streaming", "concurrency", "provisioned",
            "timeout", "vpc", "event-source", "sqs", "eventbridge", "bedrock",
            "error", "retry", "dlq", "destination", "lambda-edge", "security",
            "iam", "monitor", "xray", "cloudwatch", "throttl", "quota",
        ],
    },
    "api-gateway": {
        "tier": 2,
        "category": "orchestration",
        "domains": ["D2", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/apigateway/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": [
            "websocket", "stream", "throttl", "usage-plan", "cache", "caching",
            "authorizer", "cognito", "iam", "canary", "request-validation",
            "openapi", "private-api", "vpc", "waf", "xray", "cloudwatch",
            "logging", "integration", "lambda", "step-functions",
        ],
    },
    "appsync": {
        "tier": 2,
        "category": "orchestration",
        "domains": ["D2"],
        "sitemap": "https://docs.aws.amazon.com/appsync/latest/devguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["subscription", "real-time", "bedrock", "resolver", "lambda", "auth", "cognito", "iam", "caching", "security", "what-is"],
    },
    "appconfig": {
        "tier": 2,
        "category": "orchestration",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/appconfig/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "feature-flag", "deployment", "rollback", "validator", "lambda", "monitor", "alarm"],
    },
    "amplify-ai": {
        "tier": 2,
        "category": "devtools",
        "domains": ["D2"],
        "sitemap": "https://docs.amplify.aws/sitemap.xml",
        "filter_mode": "prefix",
        "include_prefixes": [
            "https://docs.amplify.aws/react/ai/",
            "https://docs.amplify.aws/react/frontend/ai/",
        ],
    },
    "kiro": {
        "tier": 2,
        "category": "devtools",
        "domains": ["D2"],
        "sitemap": "https://kiro.dev/sitemap.xml",
        "filter_mode": "prefix",
        "include_prefixes": [
            "https://kiro.dev/docs/",
        ],
    },

    # =========================================================================
    # TIER 3: Security, Governance, Observability, Data Pipelines, Containers,
    #         Networking & Enterprise Infrastructure (tightly filtered)
    # =========================================================================
    "iam": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/IAM/latest/UserGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["access-analyzer", "condition", "least-privilege", "role", "identity-based", "resource-based", "permission-boundar", "scp", "federat", "best-practice"],
    },
    "iam-identity-center": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/singlesignon/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "trusted-identity-propagation", "application", "permission-set", "federat", "q-business", "q-developer", "sagemaker", "security"],
    },
    "kms": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/kms/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["key-policy", "grant", "envelope", "data-key", "rotation", "multi-region", "cmk", "cryptographic", "best-practice", "concepts"],
    },
    "encryption-sdk": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/encryption-sdk/latest/developer-guide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["concepts", "how-it-works", "data-key-caching", "kms", "keyring", "best-practice", "introduction"],
    },
    "secrets-manager": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/secretsmanager/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["intro", "rotation", "retrieve", "cache", "privatelink", "vpc", "kms", "policy", "best-practice"],
    },
    "macie": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/macie/latest/user/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "discovery", "sensitive-data", "pii", "finding", "custom-data-identifier", "automated", "remediat", "eventbridge"],
    },
    "cognito": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/cognito/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["user-pool", "identity-pool", "jwt", "token", "oauth", "federat", "api-gateway", "security", "what-is"],
    },
    "waf": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/waf/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["waf-chapter", "rate-based", "managed-rule", "api-gateway", "cloudfront", "alb", "logging", "bot-control"],
    },
    "privatelink": {
        "tier": 3,
        "category": "networking",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/vpc/latest/privatelink/sitemap.xml",
        "filter_mode": "all",
    },
    "vpc": {
        "tier": 3,
        "category": "networking",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/vpc/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["endpoint", "privatelink", "security-group", "nacl", "nat", "flow-log", "subnet", "route-table"],
    },
    "cloudfront": {
        "tier": 3,
        "category": "networking",
        "domains": ["D2", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["lambda-at-edge", "cloudfront-function", "cache", "oac", "signed", "streaming", "waf", "origin"],
    },
    "elb": {
        "tier": 3,
        "category": "networking",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/elasticloadbalancing/latest/userguide/sitemap.xml",
        "filter_mode": "all",
    },
    "global-accelerator": {
        "tier": 3,
        "category": "networking",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/global-accelerator/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "how-it-works", "health-check", "failover", "endpoint-group", "traffic-dial"],
    },
    "route53": {
        "tier": 3,
        "category": "networking",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["routing-policy", "failover", "latency", "health-check", "private-hosted-zone"],
    },
    "cloudwatch": {
        "tier": 3,
        "category": "observability",
        "domains": ["D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/sitemap.xml",
        "filter_mode": "topics",
        "topics": [
            "anomaly", "synthetics", "canary", "bedrock", "genai", "generative-ai",
            "application-signals", "alarm", "dashboard", "metric-math",
            "embedded-metric", "custom-metric", "contributor-insights",
        ],
    },
    "cloudwatch-logs": {
        "tier": 3,
        "category": "observability",
        "domains": ["D3", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["logs-insights", "data-protection", "mask", "pii", "metric-filter", "subscription", "retention", "kms", "live-tail"],
    },
    "xray": {
        "tier": 3,
        "category": "observability",
        "domains": ["D2", "D4", "D5"],
        "sitemap": "https://docs.aws.amazon.com/xray/latest/devguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["concepts", "segment", "subsegment", "sampling", "annotation", "metadata", "service-map", "lambda", "api-gateway", "ecs", "step-functions", "opentelemetry"],
    },
    "cloudtrail": {
        "tier": 3,
        "category": "observability",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/awscloudtrail/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["data-event", "management-event", "lake", "insights", "kms", "log-file-integrity", "cloudwatch", "bedrock"],
    },
    "cost-management": {
        "tier": 3,
        "category": "observability",
        "domains": ["D4"],
        "sitemap": "https://docs.aws.amazon.com/cost-management/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "ce-", "cost-anomaly", "anomaly", "cost-explorer", "cost-category", "forecast"],
    },
    "grafana": {
        "tier": 3,
        "category": "observability",
        "domains": ["D4"],
        "sitemap": "https://docs.aws.amazon.com/grafana/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "cloudwatch", "xray", "prometheus", "alert", "dashboard", "sso", "iam"],
    },
    "amazon-q-chat": {
        "tier": 3,
        "category": "observability",
        "domains": ["D4"],
        "sitemap": "https://docs.aws.amazon.com/chatbot/latest/adminguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "getting-started", "cloudwatch", "sns", "slack", "teams", "guardrail", "iam"],
    },
    "systems-manager": {
        "tier": 3,
        "category": "governance",
        "domains": ["D1", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/systems-manager/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["parameter-store", "securestring", "automation", "appconfig", "incident", "compliance"],
    },
    "service-catalog": {
        "tier": 3,
        "category": "governance",
        "domains": ["D1", "D3"],
        "sitemap": "https://docs.aws.amazon.com/servicecatalog/latest/adminguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["introduction", "portfolio", "product", "constraint", "launch-constraint", "sagemaker", "governance"],
    },
    "well-architected-tool": {
        "tier": 3,
        "category": "governance",
        "domains": ["D1", "D3", "D4"],
        "sitemap": "https://docs.aws.amazon.com/wellarchitected/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["intro", "lens", "custom-lens", "workload", "review", "milestone", "risk"],
    },
    "auto-scaling": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D4"],
        "sitemap": "https://docs.aws.amazon.com/autoscaling/application/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "sagemaker", "ecs", "dynamodb", "target-tracking", "step-scaling", "scheduled", "cooldown"],
    },
    "glue": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D3"],
        "sitemap": "https://docs.aws.amazon.com/glue/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["data-quality", "catalog", "crawler", "lineage", "pii", "detect-pii", "schema-registry", "security", "kms"],
    },
    "lake-formation": {
        "tier": 3,
        "category": "ai-security",
        "domains": ["D3"],
        "sitemap": "https://docs.aws.amazon.com/lake-formation/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "lf-tag", "column", "cell", "row", "cross-account", "grant", "permission", "data-filter", "governance"],
    },
    "athena": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D4"],
        "sitemap": "https://docs.aws.amazon.com/athena/latest/ug/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "federated", "workgroup", "partition", "glue", "lake-formation", "encryption", "cost"],
    },
    "emr": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1"],
        "sitemap": "https://docs.aws.amazon.com/emr/latest/ManagementGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["emr-what-is", "serverless", "spark", "security", "encryption", "lake-formation", "autoscaling"],
    },
    "kinesis": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/streams/latest/dev/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["introduction", "on-demand", "enhanced-fan-out", "lambda", "encryption", "kms", "shard", "consumer"],
    },
    "msk": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/msk/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "serverless", "lambda", "iam-access-control", "encryption", "privatelink", "connect"],
    },
    "eventbridge": {
        "tier": 3,
        "category": "orchestration",
        "domains": ["D1", "D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/eventbridge/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "event-bus", "rule", "pattern", "pipe", "scheduler", "dlq", "retry", "archive", "replay", "s3"],
    },
    "sqs": {
        "tier": 3,
        "category": "orchestration",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["welcome", "fifo", "dead-letter", "visibility-timeout", "lambda", "long-polling", "encryption", "kms", "batch"],
    },
    "sns": {
        "tier": 3,
        "category": "orchestration",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/sns/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["welcome", "fifo", "filter", "fanout", "sqs", "encryption", "kms", "dead-letter"],
    },
    "appflow": {
        "tier": 3,
        "category": "orchestration",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/appflow/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "connector", "s3", "schedule", "privatelink", "kms", "transform"],
    },
    "ecs": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AmazonECS/latest/developerguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["fargate", "gpu", "autoscaling", "task-role", "secrets", "service-connect", "blue-green", "rolling", "logging"],
    },
    "eks": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/eks/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "gpu", "inferentia", "karpenter", "fargate", "pod-identity", "irsa", "autoscal", "observability"],
    },
    "ecr": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/AmazonECR/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "image-scanning", "lifecycle", "replication", "encryption", "privatelink", "immutable"],
    },
    "apprunner": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2"],
        "sitemap": "https://docs.aws.amazon.com/apprunner/latest/dg/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "autoscaling", "vpc", "iam", "observability", "deploy"],
    },
    "ec2": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["accelerated-computing", "gpu", "inferentia", "trainium", "instance-types", "ebs-optimi", "ebs-volume", "ebs-encryption", "imds", "security-iam"],
    },
    "outposts": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/outposts/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "connectivity", "s3", "local-gateway", "security", "data-residency"],
    },
    "wavelength": {
        "tier": 3,
        "category": "compute-containers",
        "domains": ["D2", "D4"],
        "sitemap": "https://docs.aws.amazon.com/wavelength/latest/developerguide/sitemap.xml",
        "filter_mode": "all",
    },
    "efs": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/efs/latest/ug/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["whatis", "lambda", "ecs", "eks", "access-point", "encryption", "performance", "lifecycle"],
    },
    "datasync": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/datasync/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "s3", "efs", "schedule", "privatelink", "encryption", "filter"],
    },
    "transfer-family": {
        "tier": 3,
        "category": "storage-data",
        "domains": ["D1", "D2"],
        "sitemap": "https://docs.aws.amazon.com/transfer/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["what-is", "s3", "workflow", "connector", "vpc", "security"],
    },
    "connect": {
        "tier": 3,
        "category": "enterprise-apps",
        "domains": ["D2"],
        "sitemap": "https://docs.aws.amazon.com/connect/latest/adminguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": CONNECT_AI_TOPICS,
    },
    "cdk": {
        "tier": 3,
        "category": "devtools",
        "domains": ["D2"],
        "sitemap": "https://docs.aws.amazon.com/cdk/v2/guide/sitemap.xml",
        "filter_mode": "topics",
        "topics": DEVTOOLS_CICD_TOPICS,
    },
    "cloudformation": {
        "tier": 3,
        "category": "devtools",
        "domains": ["D2"],
        "sitemap": "https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["welcome", "changeset", "drift", "rollback", "stackset", "guard", "nested", "best-practice"],
    },
    "codepipeline": {
        "tier": 3,
        "category": "devtools",
        "domains": ["D2", "D5"],
        "sitemap": "https://docs.aws.amazon.com/codepipeline/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": DEVTOOLS_CICD_TOPICS,
    },
    "codebuild": {
        "tier": 3,
        "category": "devtools",
        "domains": ["D2", "D5"],
        "sitemap": "https://docs.aws.amazon.com/codebuild/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": DEVTOOLS_CICD_TOPICS,
    },
    "codedeploy": {
        "tier": 3,
        "category": "devtools",
        "domains": ["D2", "D5"],
        "sitemap": "https://docs.aws.amazon.com/codedeploy/latest/userguide/sitemap.xml",
        "filter_mode": "topics",
        "topics": DEVTOOLS_CICD_TOPICS,
    },
    "codeartifact": {
        "tier": 3,
        "category": "devtools",
        "domains": ["D2", "D3"],
        "sitemap": "https://docs.aws.amazon.com/codeartifact/latest/ug/sitemap.xml",
        "filter_mode": "topics",
        "topics": ["welcome", "upstream", "policy", "vpc", "privatelink", "security"],
    },
}

SOURCE_PRIORITY = {name: idx for idx, name in enumerate(AIP_SOURCES.keys())}


# ---------------------------------------------------------------------------
# Pure helper functions (unit-testable)
# ---------------------------------------------------------------------------
def parse_sitemap_xml(xml_bytes):
    """Parse sitemap XML (urlset or sitemapindex) into a list of URLs."""
    urls = []
    child_sitemaps = []
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        print(f"  XML parse error: {exc}")
        return urls, child_sitemaps

    ns = {"ns": "http://www.sitemaps.org/schemas/sitemap/0.9"}
    for loc in root.findall(".//ns:url/ns:loc", ns):
        if loc.text:
            urls.append(loc.text.strip().replace("\n", ""))
    for loc in root.findall(".//ns:sitemap/ns:loc", ns):
        if loc.text:
            child_sitemaps.append(loc.text.strip().replace("\n", ""))

    # Fallback for sitemaps without XML namespace
    if not urls and not child_sitemaps:
        for loc in root.findall(".//url/loc"):
            if loc.text:
                urls.append(loc.text.strip().replace("\n", ""))
        for loc in root.findall(".//sitemap/loc"):
            if loc.text:
                child_sitemaps.append(loc.text.strip().replace("\n", ""))

    return urls, child_sitemaps


def select_latest_mcp_urls(urls):
    """
    From modelcontextprotocol.io sitemap URLs, pick only the latest dated
    non-draft version under /docs/<YYYY-MM-DD>/ and /specification/<YYYY-MM-DD>/
    (excluding changelog/deprecated/schema).
    """
    date_pattern = re.compile(r"/(?:docs|specification)/(\d{4}-\d{2}-\d{2})/")
    dates = sorted({m.group(1) for u in urls if (m := date_pattern.search(u))})
    if not dates:
        return [
            u for u in urls
            if ("/docs/" in u or "/specification/" in u)
            and "/draft/" not in u
            and "/community/" not in u
        ]

    latest_date = dates[-1]
    selected = []
    for u in urls:
        lower = u.lower()
        if f"/docs/{latest_date}/" in u or f"/specification/{latest_date}/" in u:
            if any(skip in lower for skip in ("/changelog", "/deprecated", "/schema")):
                continue
            selected.append(u)
    return selected


def extract_url_slug(url, sitemap_url=None):
    """
    Extract the page-specific relative path without the guide prefix or .html
    extension so topic matching tests the page itself rather than the service
    name or file extension (e.g. 'ml' inside '.html').
    """
    relative = url
    if sitemap_url:
        base_dir = sitemap_url.rsplit("/", 1)[0] + "/"
        if url.startswith(base_dir):
            relative = url[len(base_dir):]
        else:
            relative = url.rsplit("/", 1)[-1]
    else:
        relative = url.split("://", 1)[-1].split("/", 1)[-1]

    relative = re.sub(r"\.html?$", "", relative, flags=re.IGNORECASE)
    return relative.lower()


def filter_source_urls(service_name, raw_urls, source_cfg):
    """Apply global skip rules and source-specific inclusion filters."""
    mode = source_cfg.get("filter_mode", "all")
    source_skips = [p.lower() for p in source_cfg.get("skip_patterns", [])]
    sitemap_url = source_cfg.get("sitemap")

    candidate_urls = (
        select_latest_mcp_urls(raw_urls) if mode == "mcp_latest" else raw_urls
    )

    filtered = []
    seen = set()
    for url in candidate_urls:
        if url in seen:
            continue
        url_lower = url.lower()

        if any(skip in url_lower for skip in GLOBAL_SKIP_PATTERNS):
            continue
        if source_skips and any(skip in url_lower for skip in source_skips):
            continue

        include = False
        if mode in ("all", "mcp_latest"):
            include = True
        elif mode == "prefix":
            prefixes = source_cfg.get("include_prefixes", [])
            include = any(url.startswith(prefix) for prefix in prefixes)
        elif mode == "topics":
            topics = source_cfg.get("topics", [])
            slug = extract_url_slug(url, sitemap_url)
            include = any(topic in slug for topic in topics)

        if include:
            seen.add(url)
            filtered.append({
                "url": url,
                "service": service_name,
                "tier": source_cfg["tier"],
                "category": source_cfg["category"],
                "domains": source_cfg["domains"],
            })

    return filtered


def sort_urls_by_priority(url_entries):
    """Sort URL entries by (tier, source priority order, url) for optimal backfill."""
    return sorted(
        url_entries,
        key=lambda item: (
            item.get("tier", 99),
            SOURCE_PRIORITY.get(item.get("service", ""), 999),
            item["url"],
        ),
    )


def chunk_section_text(content, max_chars=MAX_CHUNK_CHARS, overlap_chars=CHUNK_OVERLAP_CHARS):
    """
    Split long section content into overlapping chunks on paragraph/sentence
    boundaries so no exam details are lost to hard truncation.
    """
    cleaned = content.strip()
    if not cleaned:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]

    chunks = []
    start = 0
    total_len = len(cleaned)

    while start < total_len:
        end = min(start + max_chars, total_len)
        if end < total_len:
            # Prefer splitting on paragraph boundary, then sentence, then whitespace
            para_break = cleaned.rfind("\n\n", start + max_chars // 2, end)
            if para_break != -1:
                end = para_break
            else:
                sent_break = cleaned.rfind(". ", start + max_chars // 2, end)
                if sent_break != -1:
                    end = sent_break + 1
                else:
                    space_break = cleaned.rfind(" ", start + max_chars // 2, end)
                    if space_break != -1:
                        end = space_break

        chunk = cleaned[start:end].strip()
        if chunk:
            chunks.append(chunk)

        if end >= total_len:
            break

        next_start = max(end - overlap_chars, start + 1)
        start = next_start

    return chunks


def extract_page_sections(html_bytes, url_info):
    """Extract clean title and structured heading/content sections from HTML."""
    soup = BeautifulSoup(html_bytes, "lxml")

    for tag in soup.find_all(["script", "style", "nav", "footer", "header", "aside", "noscript"]):
        tag.decompose()

    title_tag = soup.find("h1") or soup.find("title")
    title = title_tag.get_text(" ", strip=True) if title_tag else ""
    title = re.sub(r"\s*[-–|]\s*(Amazon Web Services|AWS Documentation|Strands Agents|Kiro|Agent Squad).*$", "", title, flags=re.IGNORECASE).strip()

    main_content = (
        soup.find("div", {"id": "main-col-body"})
        or soup.find("main")
        or soup.find("article")
        or soup.find("div", {"id": "main-content"})
        or soup.find("div", {"class": "awsdocs-content"})
        or soup.find("body")
    )

    def _clean_element(el):
        text = el.get_text(" ", strip=True)
        return re.sub(r"\s+", " ", text).strip()

    sections = []
    if main_content:
        current_section = {"heading": "", "content": ""}
        for element in main_content.find_all(
            ["h1", "h2", "h3", "h4", "p", "ul", "ol", "pre", "table", "blockquote"]
        ):
            # Skip nested list/paragraph elements already captured by an ancestor table/list/blockquote
            if element.find_parent(["table", "pre", "blockquote"]):
                continue
            if element.name == "p" and element.find_parent(["ul", "ol"]):
                continue

            if element.name in ("h1", "h2", "h3", "h4"):
                if current_section["content"].strip():
                    sections.append(current_section)
                current_section = {
                    "heading": _clean_element(element),
                    "content": "",
                }
            else:
                text = _clean_element(element)
                if text:
                    current_section["content"] += text + "\n\n"

        if current_section["content"].strip():
            sections.append(current_section)

    sections = [s for s in sections if len(s["content"].strip()) >= 40]

    return {
        "url": url_info["url"],
        "service": url_info["service"],
        "tier": url_info["tier"],
        "category": url_info["category"],
        "domains": url_info["domains"],
        "title": title,
        "sections": sections,
        "scraped_at": datetime.now().isoformat(),
    }


def build_document_chunks(scraped_pages):
    """Convert scraped pages into embedding-ready chunks with AIP-C01 metadata."""
    chunks = []
    for page in scraped_pages:
        url = page["url"]
        service = page["service"]
        tier = page["tier"]
        category = page["category"]
        domains = page["domains"]
        title = page["title"]
        scraped_at = page["scraped_at"]

        chunk_counter = 0
        for section in page["sections"]:
            heading = section["heading"]
            content = section["content"]
            if not content.strip() or len(content.strip()) < 40:
                continue

            for piece in chunk_section_text(content):
                header = (
                    f"Exam: AWS Certified Generative AI Developer - Professional (AIP-C01)\n"
                    f"Service: {service}\n"
                    f"Category: {category}\n"
                    f"Domains: {', '.join(domains)}\n"
                    f"Title: {title}\n"
                )
                if heading:
                    header += f"Section: {heading}\n\n"
                else:
                    header += "\n"

                chunk_text = header + piece
                chunk_id = hashlib.md5(f"aip-c01|{url}|{chunk_counter}".encode()).hexdigest()
                chunks.append({
                    "id": chunk_id,
                    "url": url,
                    "text": chunk_text,
                    "metadata": {
                        "url": url,
                        "service": service,
                        "category": category,
                        "tier": tier,
                        "domains": domains,
                        "title": title[:300],
                        "section": heading[:300],
                        "chunk_index": chunk_counter,
                        "text": chunk_text[:MAX_METADATA_TEXT_CHARS],
                        "scraped_at": scraped_at,
                        "exam": "AIP-C01",
                    },
                })
                chunk_counter += 1

    return chunks


# ---------------------------------------------------------------------------
# Client factories & staging helpers
# ---------------------------------------------------------------------------
def get_pinecone_client():
    api_key = os.environ.get("PINECONE_API_KEY")
    return Pinecone(api_key=api_key)


def get_openai_client():
    api_key = os.environ.get("OPENAI_API_KEY")
    return OpenAI(api_key=api_key)


def _staging_file_path(context):
    run_id = context.get("run_id") or "manual"
    run_hash = hashlib.md5(run_id.encode()).hexdigest()[:12]
    staging_dir = Path(STAGING_DIR)
    staging_dir.mkdir(parents=True, exist_ok=True)
    return str(staging_dir / f"scraped_pages_{run_hash}.json")


def _get_dag_conf(context):
    dag_run = context.get("dag_run")
    if dag_run and getattr(dag_run, "conf", None):
        return dag_run.conf
    return {}


# ---------------------------------------------------------------------------
# Task 1: Fetch and filter URLs from all AIP-C01 documentation sources
# ---------------------------------------------------------------------------
def fetch_service_sitemaps(**context):
    """Fetch sitemaps and curated seeds for all in-scope AIP-C01 sources."""
    conf = _get_dag_conf(context)
    requested_tiers = conf.get("tiers")
    requested_services = conf.get("services")

    selected_sources = {}
    for name, cfg in AIP_SOURCES.items():
        if requested_tiers and cfg["tier"] not in requested_tiers:
            continue
        if requested_services and name not in requested_services:
            continue
        selected_sources[name] = cfg

    print(f"Fetching sitemaps for {len(selected_sources)} AIP-C01 sources...")

    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    })

    all_filtered = []
    failed_sitemaps = []

    for service_name, cfg in selected_sources.items():
        raw_urls = list(CURATED_SEEDS.get(service_name, []))
        sitemap_url = cfg.get("sitemap")

        if sitemap_url:
            try:
                response = session.get(sitemap_url, timeout=30)
                if response.status_code == 200:
                    urls, child_sitemaps = parse_sitemap_xml(response.content)
                    raw_urls.extend(urls)
                    for child_url in child_sitemaps:
                        child_resp = session.get(child_url, timeout=30)
                        if child_resp.status_code == 200:
                            child_urls, _ = parse_sitemap_xml(child_resp.content)
                            raw_urls.extend(child_urls)
                else:
                    print(f"  Warning: {service_name} sitemap returned {response.status_code}")
                    failed_sitemaps.append(service_name)
            except Exception as exc:
                print(f"  Error fetching sitemap for {service_name}: {exc}")
                failed_sitemaps.append(service_name)
            time.sleep(0.2)

        filtered = filter_source_urls(service_name, raw_urls, cfg)
        all_filtered.extend(filtered)
        print(f"  [T{cfg['tier']}] {service_name:28s}: {len(raw_urls):4d} raw -> {len(filtered):4d} in-scope")

    # Deduplicate across overlapping sources while keeping highest-priority tier
    prioritized = sort_urls_by_priority(all_filtered)
    deduped = []
    seen_urls = set()
    for item in prioritized:
        if item["url"] not in seen_urls:
            seen_urls.add(item["url"])
            deduped.append(item)

    tier_counts = {
        t: sum(1 for u in deduped if u["tier"] == t) for t in (1, 2, 3)
    }
    print(
        f"\nTotal unique AIP-C01 URLs: {len(deduped)} "
        f"(Tier 1: {tier_counts[1]}, Tier 2: {tier_counts[2]}, Tier 3: {tier_counts[3]})"
    )
    print(f"Failed sitemaps: {len(failed_sitemaps)} {failed_sitemaps}")

    context["task_instance"].xcom_push(key="all_urls", value=deduped)
    context["task_instance"].xcom_push(key="failed_sitemaps", value=failed_sitemaps)
    return len(deduped)


# ---------------------------------------------------------------------------
# Task 2: Compute prioritized delta URLs
# ---------------------------------------------------------------------------
def compute_delta_urls(**context):
    """Compare discovered URLs with previously scraped registry and prioritize Tier 1 first."""
    all_urls = context["task_instance"].xcom_pull(
        task_ids="fetch_service_sitemaps",
        key="all_urls",
    ) or []

    conf = _get_dag_conf(context)
    force_refresh = bool(conf.get("force_refresh", False))
    max_urls = int(conf.get("max_urls", DEFAULT_MAX_URLS_PER_RUN))

    try:
        scraped_metadata = Variable.get(AIRFLOW_VARIABLE_NAME, deserialize_json=True) or {}
    except Exception:
        scraped_metadata = {}

    if force_refresh:
        new_urls = list(all_urls)
    else:
        new_urls = [u for u in all_urls if u["url"] not in scraped_metadata]

    new_urls = sort_urls_by_priority(new_urls)

    print(f"Delta: {len(new_urls)} URLs pending (previously scraped: {len(scraped_metadata)})")
    if len(new_urls) > max_urls:
        print(f"Limiting batch to top {max_urls} highest-priority URLs for this run")
        new_urls = new_urls[:max_urls]

    batch_tiers = {t: sum(1 for u in new_urls if u["tier"] == t) for t in (1, 2, 3)}
    print(f"Batch composition -> Tier 1: {batch_tiers[1]}, Tier 2: {batch_tiers[2]}, Tier 3: {batch_tiers[3]}")

    context["task_instance"].xcom_push(key="delta_urls", value=new_urls)
    return len(new_urls)


# ---------------------------------------------------------------------------
# Task 3: Scrape delta pages and write staging JSON
# ---------------------------------------------------------------------------
def scrape_pages(**context):
    """Scrape delta URLs sequentially with polite rate limiting and stage to disk."""
    delta_urls = context["task_instance"].xcom_pull(
        task_ids="compute_delta_urls",
        key="delta_urls",
    ) or []

    staging_path = _staging_file_path(context)
    if not delta_urls:
        print("No new URLs to scrape")
        Path(staging_path).write_text("[]", encoding="utf-8")
        context["task_instance"].xcom_push(key="staging_path", value=staging_path)
        return 0

    print(f"Scraping {len(delta_urls)} AIP-C01 documentation pages...")

    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    })

    scraped_pages = []
    for idx, url_info in enumerate(delta_urls):
        if (idx + 1) % 50 == 0:
            print(f"Progress: {idx + 1}/{len(delta_urls)} (scraped: {len(scraped_pages)})")

        try:
            response = session.get(url_info["url"], timeout=20)
            response.raise_for_status()
            page = extract_page_sections(response.content, url_info)
            if page["sections"]:
                scraped_pages.append(page)
        except Exception as exc:
            print(f"Error scraping {url_info['url']}: {exc}")

        if idx < len(delta_urls) - 1:
            time.sleep(0.35)

    Path(staging_path).write_text(json.dumps(scraped_pages), encoding="utf-8")
    print(f"Successfully scraped {len(scraped_pages)}/{len(delta_urls)} pages -> {staging_path}")

    context["task_instance"].xcom_push(key="staging_path", value=staging_path)
    return len(scraped_pages)


# ---------------------------------------------------------------------------
# Task 4: Chunk, batch-embed with OpenAI, and upsert to Pinecone
# ---------------------------------------------------------------------------
def update_pinecone(**context):
    """Embed staged AIP-C01 chunks in batches and upsert to Pinecone."""
    staging_path = context["task_instance"].xcom_pull(
        task_ids="scrape_pages",
        key="staging_path",
    )
    if not staging_path or not Path(staging_path).exists():
        print("No staging file found; skipping Pinecone update")
        context["task_instance"].xcom_push(key="indexed_pages", value=[])
        return 0

    scraped_pages = json.loads(Path(staging_path).read_text(encoding="utf-8"))
    if not scraped_pages:
        print("No pages to update in Pinecone")
        context["task_instance"].xcom_push(key="indexed_pages", value=[])
        return 0

    chunks = build_document_chunks(scraped_pages)
    if not chunks:
        print("No valid text chunks produced from scraped pages")
        context["task_instance"].xcom_push(key="indexed_pages", value=[])
        return 0

    pc = get_pinecone_client()
    index_name = os.environ.get("PINECONE_AWS_AIP_INDEX_NAME", DEFAULT_PINECONE_INDEX)
    embedding_model = os.environ.get("OPENAI_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL)

    existing_indexes = [idx.name for idx in pc.list_indexes()]
    if index_name not in existing_indexes:
        print(f"Creating Pinecone index '{index_name}' (dim={EMBEDDING_DIMENSION}, cosine)...")
        pc.create_index(
            name=index_name,
            dimension=EMBEDDING_DIMENSION,
            metric="cosine",
            spec=ServerlessSpec(cloud="aws", region="us-east-1"),
        )
        time.sleep(10)

    index = pc.Index(index_name)
    openai_client = get_openai_client()

    vectors_to_upsert = []
    succeeded_urls = set()

    print(f"Generating embeddings for {len(chunks)} chunks with model '{embedding_model}'...")
    for start in range(0, len(chunks), EMBEDDING_BATCH_SIZE):
        batch = chunks[start : start + EMBEDDING_BATCH_SIZE]
        inputs = [c["text"][:8000] for c in batch]
        try:
            response = openai_client.embeddings.create(
                model=embedding_model,
                input=inputs,
            )
            for chunk, item in zip(batch, response.data):
                metadata = dict(chunk["metadata"])
                metadata["embedding_model"] = embedding_model
                vectors_to_upsert.append({
                    "id": chunk["id"],
                    "values": item.embedding,
                    "metadata": metadata,
                })
                succeeded_urls.add(chunk["url"])
        except Exception as batch_exc:
            print(f"Batch embedding error ({start}..{start + len(batch)}): {batch_exc}; retrying per item")
            for chunk in batch:
                try:
                    resp = openai_client.embeddings.create(
                        model=embedding_model,
                        input=chunk["text"][:8000],
                    )
                    metadata = dict(chunk["metadata"])
                    metadata["embedding_model"] = embedding_model
                    vectors_to_upsert.append({
                        "id": chunk["id"],
                        "values": resp.data[0].embedding,
                        "metadata": metadata,
                    })
                    succeeded_urls.add(chunk["url"])
                except Exception as item_exc:
                    print(f"  Skipping chunk {chunk['id']} ({chunk['url']}): {item_exc}")
        time.sleep(0.15)

    total_batches = (len(vectors_to_upsert) + PINECONE_UPSERT_BATCH_SIZE - 1) // PINECONE_UPSERT_BATCH_SIZE
    upserted_urls = set()
    for idx in range(0, len(vectors_to_upsert), PINECONE_UPSERT_BATCH_SIZE):
        batch = vectors_to_upsert[idx : idx + PINECONE_UPSERT_BATCH_SIZE]
        index.upsert(vectors=batch)
        for vec in batch:
            upserted_urls.add(vec["metadata"]["url"])
        print(f"Upserted batch {idx // PINECONE_UPSERT_BATCH_SIZE + 1}/{total_batches}")
        time.sleep(0.5)

    indexed_pages = [
        {
            "url": page["url"],
            "scraped_at": page["scraped_at"],
            "title": page["title"],
            "service": page["service"],
            "tier": page["tier"],
            "category": page["category"],
        }
        for page in scraped_pages
        if page["url"] in upserted_urls
    ]

    print(
        f"Successfully upserted {len(vectors_to_upsert)} vectors across "
        f"{len(indexed_pages)} pages to Pinecone index '{index_name}'"
    )
    context["task_instance"].xcom_push(key="indexed_pages", value=indexed_pages)
    return len(vectors_to_upsert)


# ---------------------------------------------------------------------------
# Task 5: Persist successfully indexed URLs to Airflow Variable & cleanup
# ---------------------------------------------------------------------------
def update_scraped_urls_variable(**context):
    """Record only successfully indexed URLs in the Airflow Variable and remove staging file."""
    indexed_pages = context["task_instance"].xcom_pull(
        task_ids="update_pinecone",
        key="indexed_pages",
    ) or []
    staging_path = context["task_instance"].xcom_pull(
        task_ids="scrape_pages",
        key="staging_path",
    )

    try:
        scraped_metadata = Variable.get(AIRFLOW_VARIABLE_NAME, deserialize_json=True) or {}
    except Exception:
        scraped_metadata = {}

    if indexed_pages:
        for page in indexed_pages:
            scraped_metadata[page["url"]] = {
                "scraped_at": page["scraped_at"],
                "title": page["title"],
                "service": page["service"],
                "tier": page["tier"],
                "category": page["category"],
            }
        Variable.set(AIRFLOW_VARIABLE_NAME, scraped_metadata, serialize_json=True)
        print(f"Updated '{AIRFLOW_VARIABLE_NAME}' registry. Total indexed URLs: {len(scraped_metadata)}")
    else:
        print("No newly indexed pages; variable unchanged")

    if staging_path and Path(staging_path).exists():
        try:
            Path(staging_path).unlink()
        except OSError as exc:
            print(f"Warning: could not remove staging file {staging_path}: {exc}")

    return len(scraped_metadata)


# ---------------------------------------------------------------------------
# Task definitions & dependencies
# ---------------------------------------------------------------------------
task_fetch_sitemaps = PythonOperator(
    task_id="fetch_service_sitemaps",
    python_callable=fetch_service_sitemaps,
    dag=dag,
)

task_compute_delta = PythonOperator(
    task_id="compute_delta_urls",
    python_callable=compute_delta_urls,
    dag=dag,
)

task_scrape = PythonOperator(
    task_id="scrape_pages",
    python_callable=scrape_pages,
    dag=dag,
)

task_update_pinecone = PythonOperator(
    task_id="update_pinecone",
    python_callable=update_pinecone,
    dag=dag,
)

task_update_variable = PythonOperator(
    task_id="update_scraped_urls_variable",
    python_callable=update_scraped_urls_variable,
    dag=dag,
)

task_fetch_sitemaps >> task_compute_delta >> task_scrape >> task_update_pinecone >> task_update_variable
