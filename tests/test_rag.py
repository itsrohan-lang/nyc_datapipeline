"""Tests for the Gold Hybrid RAG pipeline (config, SQL guardrails, documents, ingest, and chain)."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from rag.bq_tables import (
    execute_readonly_sql,
    strip_sql_fences,
    validate_readonly_sql,
    verify_promoted_gold_ready,
)
from rag.config import RagConfig


def test_rag_config_from_env_overrides(monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.delenv("RAG_LLM_PROVIDER", raising=False)
    monkeypatch.delenv("RAG_USE_VERTEXAI", raising=False)
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-proj")
    monkeypatch.setenv("NYC_TAXI_BUCKET", "demo-bucket")
    monkeypatch.setenv("BQ_RAG_DATASET", "demo_rag")
    monkeypatch.setenv("RAG_LLM_MODEL", "gemini-custom")
    monkeypatch.setenv("RAG_MAX_BYTES_BILLED", "1048576")

    cfg = RagConfig.from_env()
    assert cfg.project_id == "demo-proj"
    assert cfg.bucket == "demo-bucket"
    assert cfg.bq_dataset == "demo_rag"
    assert cfg.llm_provider == "vertex"
    assert cfg.llm_model == "gemini-custom"
    assert cfg.use_vertexai is True
    assert cfg.max_bytes_billed == 1048576
    assert cfg.fact_table_id == "demo-proj.demo_rag.gld_fact_trips"
    assert cfg.gold_trips_uri == "gs://demo-bucket/medallion/gold/gld_fact_trips/*.parquet"


def test_rag_config_switches_to_gemini_api_key_when_present(monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv("RAG_LLM_PROVIDER", raising=False)
    monkeypatch.delenv("RAG_USE_VERTEXAI", raising=False)
    monkeypatch.delenv("RAG_LLM_MODEL", raising=False)
    monkeypatch.delenv("GEMINI_MODEL", raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")

    cfg = RagConfig.from_env()
    assert cfg.llm_provider == "gemini"
    assert cfg.use_vertexai is False
    assert cfg.gemini_api_key == "test-key"
    assert cfg.llm_model == "gemini-2.5-flash"


def test_rag_config_and_chat_model_support_openrouter(monkeypatch):
    monkeypatch.delenv("RAG_LLM_PROVIDER", raising=False)
    monkeypatch.delenv("RAG_USE_VERTEXAI", raising=False)
    monkeypatch.delenv("RAG_LLM_MODEL", raising=False)
    monkeypatch.delenv("GEMINI_MODEL", raising=False)
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-test")

    cfg = RagConfig.from_env()
    assert cfg.llm_provider == "openrouter"
    assert cfg.use_vertexai is False
    assert cfg.openrouter_api_key == "sk-or-test"
    assert cfg.llm_model == "openai/gpt-4o-mini"

    pytest.importorskip("langchain_openai")
    from rag.chain import create_chat_model

    model = create_chat_model(cfg)
    assert model.model_name == "openai/gpt-4o-mini"
    assert model.openai_api_base == "https://openrouter.ai/api/v1"


def test_verify_promoted_gold_ready_requires_success_markers():
    cfg = RagConfig()

    def make_client(existing_blobs: set[str]):
        class FakeBucket:
            def blob(self, name: str):
                return SimpleNamespace(exists=lambda: name in existing_blobs)

        return SimpleNamespace(bucket=lambda _name: FakeBucket())

    ok_client = make_client({
        f"{cfg.gold_zones_prefix}/_SUCCESS",
        f"{cfg.gold_trips_prefix}/_SUCCESS",
    })
    verify_promoted_gold_ready(ok_client, cfg)

    missing_trips = make_client({f"{cfg.gold_zones_prefix}/_SUCCESS"})
    with pytest.raises(FileNotFoundError, match="gld_fact_trips"):
        verify_promoted_gold_ready(missing_trips, cfg)


def test_validate_readonly_sql_accepts_select_and_with():
    raw = "```sql\nWITH top AS (SELECT * FROM gld_monthly_summary) SELECT * FROM top;\n```"
    cleaned = validate_readonly_sql(raw, allowed_dataset="nyc_taxi_rag")
    assert cleaned.startswith("WITH top AS")
    assert not cleaned.endswith(";")
    assert strip_sql_fences("SELECT 1;") == "SELECT 1"


@pytest.mark.parametrize(
    "bad_sql",
    [
        "",
        "   ",
        "DELETE FROM gld_monthly_summary WHERE TRUE",
        "DROP TABLE gld_fact_trips",
        "CREATE TABLE evil AS SELECT 1",
        "INSERT INTO gld_dim_taxi_zones VALUES (1, 'a', 'b', 'c')",
        "SELECT 1; SELECT 2",
        "SELECT * FROM `other_dataset.secret_table`",
        "EXPORT DATA OPTIONS(uri='gs://x/*.csv') AS SELECT 1",
    ],
)
def test_validate_readonly_sql_rejects_unsafe_queries(bad_sql: str):
    with pytest.raises(ValueError):
        validate_readonly_sql(bad_sql, allowed_dataset="nyc_taxi_rag")


def test_execute_readonly_sql_enforces_byte_cap_on_dry_run():
    pytest.importorskip("google.cloud.bigquery")
    cfg = RagConfig(max_bytes_billed=1000)
    calls = []

    class FakeBQ:
        def query(self, sql, job_config=None, location=None):
            calls.append((sql, job_config.dry_run))
            return SimpleNamespace(total_bytes_processed=5000)

    with pytest.raises(ValueError, match="exceeding cap"):
        execute_readonly_sql(FakeBQ(), cfg, "SELECT * FROM gld_fact_trips")
    assert calls == [("SELECT * FROM gld_fact_trips", True)]


def test_execute_readonly_sql_returns_rows_and_truncates():
    pytest.importorskip("google.cloud.bigquery")
    cfg = RagConfig(max_bytes_billed=10_000_000)

    class FakeRow(dict):
        pass

    class FakeResult:
        def __init__(self, rows):
            self.schema = [SimpleNamespace(name="zone"), SimpleNamespace(name="trips")]
            self._rows = rows

        def __iter__(self):
            return iter(self._rows)

    class FakeBQ:
        def query(self, sql, job_config=None, location=None):
            if job_config.dry_run:
                return SimpleNamespace(total_bytes_processed=2048)
            rows = [FakeRow(zone="JFK Airport", trips=10), FakeRow(zone="Midtown", trips=8), FakeRow(zone="EWR", trips=2)]
            return SimpleNamespace(total_bytes_processed=2048, result=lambda max_results=None: FakeResult(rows))

    res = execute_readonly_sql(FakeBQ(), cfg, "SELECT zone, trips FROM gld_monthly_summary", max_rows=2)
    assert res.row_count == 2
    assert res.truncated is True
    assert res.bytes_processed == 2048
    assert res.rows == [{"zone": "JFK Airport", "trips": 10}, {"zone": "Midtown", "trips": 8}]


def test_documents_builder_and_scrubbing():
    pytest.importorskip("langchain_core")
    from rag.documents import (
        build_run_report_documents,
        build_schema_guide_documents,
        summarize_source_columns,
    )

    cols = {
        "yellow_tripdata_2024-01.parquet": ["VendorID", "fare_amount"],
        "yellow_tripdata_2025-01.parquet": ["VendorID", "fare_amount", "cbd_congestion_fee"],
    }
    summary = summarize_source_columns(cols)
    assert "Distinct source schemas across 2 files: 2" in summary
    assert "cbd_congestion_fee" in summary

    report_payload = {
        "run_id": "run_1",
        "status": "validated",
        "generated_at": "2026-11-30T12:00:00Z",
        "git_sha": "abc123",
        "counts": {"bronze_trips": 100, "silver_trips": 95, "gold_trips": 95, "gold_zones": 265},
        "keep_ratio": 0.95,
        "counts_by_month": {"2024-01": 95},
        "silver_rejections": {"negative_duration": 5},
        "quality_metrics": {"rejection_rate": 0.05, "gate": {"passed": True, "failed_checks": []}},
        "dataproc": {"cluster_name": "secret=hunter2", "email": "admin@example.com"},
        "source_columns": cols,
    }
    blob = SimpleNamespace(
        name="medallion/reports/run_1/report.json",
        download_as_text=lambda: json.dumps(report_payload),
    )
    sc = SimpleNamespace(list_blobs=lambda _b, prefix=None: [blob])
    cfg = RagConfig()

    report_docs = build_run_report_documents(sc, cfg)
    assert len(report_docs) == 1
    assert "Pipeline Run Report: run_1" in report_docs[0].page_content
    assert "hunter2" not in report_docs[0].page_content
    assert "admin@example.com" not in report_docs[0].page_content
    assert report_docs[0].metadata["doc_type"] == "run_report"
    assert report_docs[0].metadata["run_id"] == "run_1"

    guide_docs = build_schema_guide_documents(cfg)
    assert len(guide_docs) == 3
    assert all(d.metadata["doc_type"] == "schema_guide" for d in guide_docs)


def test_ingest_pipeline_indexes_documents_with_clean_metadata(monkeypatch):
    pytest.importorskip("langchain_core")
    from langchain_core.documents import Document

    from rag import ingest

    cfg = RagConfig()
    docs = [
        Document(page_content="monthly summary", metadata={"doc_type": "gold_monthly_borough", "source": "s", "month": "2024-01", "run_id": ""}),
        Document(page_content="schema guide", metadata={"doc_type": "schema_guide", "source": "s", "month": "", "run_id": ""}),
    ]
    monkeypatch.setattr(ingest, "verify_promoted_gold_ready", lambda _sc, _cfg: None)
    monkeypatch.setattr(ingest, "build_all_documents", lambda _bq, _sc, _cfg: docs)
    monkeypatch.setattr(ingest, "recreate_vector_table", lambda _bq, _cfg: None)

    recorded = []

    class FakeEmbeddings:
        def embed_documents(self, texts):
            return [[0.1, 0.2] for _ in texts]

    class FakeStore:
        def add_texts_with_embeddings(self, texts, embs, metadatas):
            recorded.append((texts, embs, metadatas))

    summary = ingest.ingest_pipeline(
        cfg,
        skip_bq_sync=True,
        bq_client=object(),
        storage_client=object(),
        embeddings=FakeEmbeddings(),
        vector_store=FakeStore(),
    )
    assert summary["documents_indexed"] == 2
    assert summary["documents_by_type"] == {"gold_monthly_borough": 1, "schema_guide": 1}
    assert len(recorded) == 1
    assert recorded[0][2][1]["month"] == ""


def test_hybrid_rag_routes_and_repairs_sql(monkeypatch):
    pytest.importorskip("langchain_core")
    from langchain_core.documents import Document
    from langchain_core.messages import AIMessage
    from langchain_core.runnables import RunnableLambda

    from rag.chain import HybridGoldRag, RouteDecision, SqlDraft, extract_message_text

    assert extract_message_text(AIMessage(content=[{"type": "thinking", "thinking": "..."}, {"type": "text", "text": "42"}])) == "42"

    class FakeStructured:
        def __init__(self, schema_cls):
            self.schema_cls = schema_cls

    class FakeLLM:
        def __init__(self, mode):
            self.mode = mode
            self.calls = []

        def with_structured_output(self, schema_cls):
            def _run(prompt_val):
                text = str(prompt_val)
                self.calls.append((schema_cls.__name__, text))
                if schema_cls is RouteDecision:
                    if self.mode == "vector":
                        return RouteDecision(
                            route="vector",
                            reasoning="Quality report question",
                            doc_type_filter="run_report",
                            refined_search_query="quality gate run report",
                            sql=None,
                        )
                    return RouteDecision(
                        route="hybrid",
                        reasoning="Needs zone info and SQL count",
                        doc_type_filter="gold_zone_dim",
                        refined_search_query="JFK Airport",
                        sql="DELETE FROM gld_monthly_summary",  # intentionally unsafe -> triggers SQL repair!
                    )
                if schema_cls is SqlDraft:
                    return SqlDraft(
                        sql="SELECT SUM(trip_count) AS trips FROM gld_monthly_summary WHERE trip_year = 2024",
                        explanation="Repaired read-only query",
                    )
                raise AssertionError(schema_cls)

            return RunnableLambda(_run)

        def __call__(self, prompt_val, **_kwargs):
            self.calls.append(("synth", str(prompt_val)))
            return AIMessage(content="Grounded answer from context.")

    class FakeVectorStore:
        def similarity_search_with_score(self, query, filter=None, k=5):
            return [
                (
                    Document(
                        page_content="JFK Airport (location_id=132)",
                        metadata={"doc_type": (filter or {}).get("doc_type", "gold_zone_dim"), "source": "bq", "month": "", "run_id": "r1"},
                    ),
                    0.12,
                )
            ]

    monkeypatch.setattr("rag.chain.get_table_schemas", lambda _bq, _cfg: "Table gld_monthly_summary (trip_year INT64, trip_count INT64)")

    class FakeRow(dict):
        pass

    class FakeResult:
        def __init__(self):
            self.schema = [SimpleNamespace(name="trips")]

        def __iter__(self):
            return iter([FakeRow(trips=1918593)])

    class FakeBQ:
        def query(self, sql, job_config=None, location=None):
            if job_config.dry_run:
                return SimpleNamespace(total_bytes_processed=1024)
            return SimpleNamespace(total_bytes_processed=1024, result=lambda max_results=None: FakeResult())

    # 1. Vector-only route
    vec_rag = HybridGoldRag(RagConfig(), llm=FakeLLM("vector"), vector_store=FakeVectorStore(), bq_client=FakeBQ())
    vec_ans = vec_rag.invoke("What was the quality gate status?")
    assert vec_ans.route == "vector"
    assert vec_ans.sql_query is None
    assert vec_ans.answer == "Grounded answer from context."
    assert len(vec_ans.sources) == 1

    # 2. Hybrid route with unsafe initial SQL -> repaired automatically
    hyb_rag = HybridGoldRag(RagConfig(), llm=FakeLLM("hybrid"), vector_store=FakeVectorStore(), bq_client=FakeBQ())
    hyb_ans = hyb_rag.invoke("How many trips in 2024 from JFK?")
    assert hyb_ans.route == "hybrid"
    assert hyb_ans.sql_query == "SELECT SUM(trip_count) AS trips FROM gld_monthly_summary WHERE trip_year = 2024"
    assert hyb_ans.sql_rows == [{"trips": 1918593}]
    assert hyb_ans.sql_error is None

    # 3. Direct retrieval without calling the LLM
    hits = hyb_rag.retrieve_only("JFK Airport", k=2)
    assert len(hits) == 1
    assert hits[0]["doc_type"] == "all" or hits[0]["content"] == "JFK Airport (location_id=132)"


def test_agentic_rag_react_loop_handles_multi_hop_and_sql_repair():
    pytest.importorskip("langgraph")
    pytest.importorskip("langchain_core")
    pytest.importorskip("google.cloud.bigquery")
    from langchain_core.documents import Document
    from langchain_core.messages import AIMessage
    from langchain_core.runnables import RunnableLambda

    from rag.agent import AgenticGoldRag

    class FakeVectorStore:
        def similarity_search_with_score(self, query, filter=None, k=5):
            return [
                (
                    Document(
                        page_content="Run r1: Quality gate passed=True.",
                        metadata={"doc_type": "run_report", "source": "gs://b/r1", "month": "", "run_id": "r1"},
                    ),
                    0.15,
                )
            ]

    class FakeRow(dict):
        pass

    class FakeResult:
        def __init__(self, rows, cols):
            self.schema = [SimpleNamespace(name=c) for c in cols]
            self._rows = rows

        def __iter__(self):
            return iter(self._rows)

    class FakeBQ:
        def query(self, sql, job_config=None, location=None):
            if job_config.dry_run:
                return SimpleNamespace(total_bytes_processed=1024)
            if "gld_dim_taxi_zones" in sql:
                rows = [FakeRow(location_id=1, borough="EWR", zone="Newark Airport", service_zone="EWR")]
                return SimpleNamespace(
                    total_bytes_processed=512,
                    result=lambda max_results=None: FakeResult(rows, ["location_id", "borough", "zone", "service_zone"]),
                )
            rows = [FakeRow(trips=5778)]
            return SimpleNamespace(
                total_bytes_processed=2048,
                result=lambda max_results=None: FakeResult(rows, ["trips"]),
            )

    class FakeAgentLLM:
        def __init__(self):
            self.turn = 0

        def bind_tools(self, _tools):
            def _call(_messages):
                self.turn += 1
                if self.turn == 1:
                    return AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "c1", "name": "list_taxi_zones", "args": {"search_term": "Newark"}},
                            {"id": "c2", "name": "search_gold_knowledge", "args": {"query": "quality gate", "doc_type": "run_report"}},
                        ],
                    )
                if self.turn == 2:
                    return AIMessage(
                        content="",
                        tool_calls=[{"id": "c3", "name": "run_gold_sql", "args": {"sql": "DROP TABLE gld_fact_trips"}}],
                    )
                if self.turn == 3:
                    return AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "c4",
                                "name": "run_gold_sql",
                                "args": {"sql": "SELECT SUM(trip_count) AS trips FROM gld_monthly_summary WHERE pickup_zone = 'Newark Airport'"},
                            }
                        ],
                    )
                return AIMessage(content="Newark Airport had 5,778 trips and quality gate passed.")

            return RunnableLambda(_call)

        def invoke(self, _messages):
            return AIMessage(content="Fallback summary.")

    rag = AgenticGoldRag(RagConfig(), llm=FakeAgentLLM(), vector_store=FakeVectorStore(), bq_client=FakeBQ(), max_steps=6)
    ans = rag.invoke("Check Newark Airport trips and run quality.")
    assert ans.route == "agentic:hybrid"
    assert ans.answer == "Newark Airport had 5,778 trips and quality gate passed."
    assert len(ans.tool_trace) == 4
    assert ans.sql_queries == ["SELECT SUM(trip_count) AS trips FROM gld_monthly_summary WHERE pickup_zone = 'Newark Airport'"]
    assert ans.sql_rows == [{"trips": 5778}]
    assert ans.sql_error is None
    assert ans.sources[0]["run_id"] == "r1"


def test_agentic_rag_respects_max_steps_budget():
    pytest.importorskip("langgraph")
    pytest.importorskip("langchain_core")
    pytest.importorskip("google.cloud.bigquery")
    from langchain_core.messages import AIMessage
    from langchain_core.runnables import RunnableLambda

    from rag.agent import AgenticGoldRag

    class LoopingLLM:
        def bind_tools(self, _tools):
            return RunnableLambda(
                lambda _msgs: AIMessage(
                    content="",
                    tool_calls=[{"id": "loop", "name": "get_gold_table_schemas", "args": {}}],
                )
            )

        def invoke(self, _msgs):
            return AIMessage(content="Stopped cleanly at step budget.")

    class FakeBQ:
        def get_table(self, table_id):
            return SimpleNamespace(schema=[SimpleNamespace(name="trip_count", field_type="INTEGER")], description="")

    class FakeVectorStore:
        def similarity_search_with_score(self, query, filter=None, k=5):
            return []

    rag = AgenticGoldRag(RagConfig(), llm=LoopingLLM(), vector_store=FakeVectorStore(), bq_client=FakeBQ(), max_steps=2)
    ans = rag.invoke("Any question")
    assert ans.answer == "Stopped cleanly at step budget."
    assert len(ans.tool_trace) == 2
