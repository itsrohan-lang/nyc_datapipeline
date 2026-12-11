"""LangChain Hybrid RAG pipeline: BigQuery Vector Search + guarded BigQuery Text-to-SQL."""
from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from langchain_core.documents import Document
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import RunnableLambda
from pydantic import BaseModel, Field

from rag.bq_tables import SqlExecutionResult, execute_readonly_sql, get_table_schemas
from rag.config import RagConfig
from rag.ingest import create_vector_store

MAX_CAPACITY_ATTEMPTS = 6


class RouteDecision(BaseModel):
    """Structured routing and optional SQL plan produced in one LLM pass."""

    route: Literal["vector", "sql", "hybrid"] = Field(
        description=(
            "Choose 'vector' for run reports, quality gates, schema drift, zone descriptions, or broad monthly summaries; "
            "'sql' for exact counts, rankings, averages, revenues, or filtered metrics; "
            "'hybrid' when both retrieved vector context (zones/reports/summaries) and BigQuery SQL calculations are helpful."
        )
    )
    reasoning: str = Field(description="Short justification for the selected route.")
    doc_type_filter: Literal["all", "gold_monthly_borough", "gold_zone_dim", "run_report", "schema_guide"] = Field(
        default="all",
        description="Optional metadata filter for BigQuery Vector Search.",
    )
    refined_search_query: str = Field(
        description="Concise semantic search query for retrieving relevant Gold summaries, zones, or run reports."
    )
    sql: str | None = Field(
        default=None,
        description="Single read-only BigQuery SELECT or WITH query when route is 'sql' or 'hybrid', else null.",
    )


class SqlDraft(BaseModel):
    """Structured BigQuery GoogleSQL output for SQL repair."""

    sql: str = Field(description="Single read-only BigQuery SELECT or WITH query.")
    explanation: str = Field(description="Brief explanation of what the query computes.")


@dataclass(frozen=True)
class RagAnswer:
    """Final synthesized answer accompanied by routing metadata, executed SQL, and vector sources."""

    question: str
    answer: str
    route: str
    routing_reason: str
    sql_query: str | None = None
    sql_rows: list[dict[str, Any]] = field(default_factory=list)
    sql_bytes_processed: int = 0
    sql_error: str | None = None
    sources: list[dict[str, Any]] = field(default_factory=list)
    tool_trace: list[dict[str, Any]] = field(default_factory=list)
    sql_queries: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def extract_message_text(message: Any) -> str:
    """Safely extract text content from LangChain AIMessage (handles Gemini content blocks)."""
    if isinstance(message, str):
        return message
    text_attr = getattr(message, "text", None)
    if text_attr is not None and not callable(text_attr):
        return str(text_attr)
    content = getattr(message, "content", message)
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
                parts.append(block["text"])
        return "".join(parts)
    return str(content)


def _invoke_with_retry(fn: Any, *args: Any, **kwargs: Any) -> Any:
    """Retry transient 403/429 capacity or rate-limit responses with exponential backoff."""
    for attempt in range(MAX_CAPACITY_ATTEMPTS):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            msg = str(exc).lower()
            retryable = any(
                marker in msg for marker in ("403", "429", "permission_denied", "resource_exhausted", "unavailable")
            )
            if not retryable or attempt == MAX_CAPACITY_ATTEMPTS - 1:
                raise
            time.sleep(2 ** (attempt + 1))
    raise AssertionError("unreachable")


def create_chat_model(cfg: RagConfig) -> Any:
    """Construct the LangChain chat model for OpenRouter, Google AI Studio, or Vertex AI."""
    if cfg.llm_provider == "openrouter":
        from langchain_openai import ChatOpenAI

        return ChatOpenAI(
            model=cfg.llm_model,
            base_url=cfg.openrouter_base_url,
            api_key=cfg.openrouter_api_key,
            temperature=0.0,
            max_retries=2,
        )

    from langchain_google_genai import ChatGoogleGenerativeAI

    if cfg.use_vertexai and cfg.llm_provider == "vertex":
        return ChatGoogleGenerativeAI(
            model=cfg.llm_model,
            vertexai=True,
            project=cfg.project_id,
            location=cfg.llm_location,
            max_retries=1,
        )
    return ChatGoogleGenerativeAI(
        model=cfg.llm_model,
        vertexai=False,
        google_api_key=cfg.gemini_api_key,
        max_retries=2,
    )


_PLAN_PROMPT = ChatPromptTemplate.from_messages([
    (
        "system",
        (
            "You plan retrieval and BigQuery SQL for an NYC Yellow Taxi Gold Medallion RAG system on GCP.\n\n"
            "1. BigQuery Vector Search (`rag_knowledge_base`) doc_type values:\n"
            "   - `gold_monthly_borough`: overall, annual, and monthly citywide/borough/top-corridor summaries (2019-2026).\n"
            "   - `gold_zone_dim`: all 265 NYC taxi zones with exact `zone`, `borough`, `location_id`, `service_zone`.\n"
            "   - `run_report`: pipeline run reports (counts, keep_ratio, silver_rejections, quality gate, Dataproc jobs, git SHA, schema drift).\n"
            "   - `schema_guide`: BigQuery table guides and SQL examples.\n\n"
            "2. Live BigQuery Gold Tables in dataset `{dataset}`:\n{schemas}\n\n"
            "Routing & SQL Rules:\n"
            "- Use 'vector' (`sql=null`) for pipeline run-report/quality/schema-drift questions, zone listings, or high-level monthly/annual summaries.\n"
            "- Use 'sql' for exact counts, rankings, multi-month or corridor filters (e.g., JFK Airport to Manhattan), or day/hour/vendor/payment metrics.\n"
            "- Use 'hybrid' when both retrieved vector context (run reports, zone info, or narrative trends) and exact BigQuery SQL calculations are needed.\n"
            "- When `route` is 'sql' or 'hybrid', set `sql` to ONE read-only SELECT or WITH statement:\n"
            "  * Prefer `gld_monthly_summary` for monthly/yearly/borough/zone aggregations.\n"
            "  * Weighted averages on `gld_monthly_summary`:\n"
            "    - avg_fare_amount: SUM(total_fare) / NULLIF(SUM(trip_count), 0)\n"
            "    - avg_distance_miles: SUM(total_distance_miles) / NULLIF(SUM(trip_count), 0)\n"
            "    - avg_duration_minutes: SUM(total_duration_minutes) / NULLIF(SUM(trip_count), 0)\n"
            "    - avg_tip_percentage: SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0)\n"
            "  * Use `gld_fact_trips` ONLY for exact `pickup_date`, hour-of-day, `vendor_id`, `payment_type_id`, or `passenger_count`, "
            "and ALWAYS include a `pickup_date` filter (`WHERE pickup_date BETWEEN DATE '...' AND DATE '...'`).\n"
            "  * Exact TLC airport zone names: 'JFK Airport', 'LaGuardia Airport', 'Newark Airport'.\n"
            "  * Include `LIMIT 25` (or smaller) on non-scalar results."
        ),
    ),
    ("human", "Question: {question}"),
])

_SQL_REPAIR_PROMPT = ChatPromptTemplate.from_messages([
    (
        "system",
        (
            "You fix read-only BigQuery GoogleSQL queries over dataset `{dataset}`.\n"
            "Schemas:\n{schemas}\n\n"
            "Retrieved zone/schema context:\n{context}\n\n"
            "Return ONE valid read-only SELECT or WITH query respecting partition filters and LIMIT <= 25."
        ),
    ),
    (
        "human",
        (
            "Question: {question}\n\n"
            "Failed SQL:\n{failed_sql}\n\n"
            "Error:\n{error}"
        ),
    ),
])

_SYNTHESIS_PROMPT = ChatPromptTemplate.from_messages([
    (
        "system",
        (
            "You are an analytics and data-platform assistant for the NYC Yellow Taxi Gold Medallion pipeline.\n"
            "Answer ONLY using the retrieved vector documents and BigQuery SQL results below.\n"
            "Rules:\n"
            "- Cite exact numbers, dates, zone names, run IDs, and metrics from the provided context.\n"
            "- Do not invent or extrapolate values not present in the retrieved documents or SQL output.\n"
            "- If SQL failed or context is missing, state the gap clearly."
        ),
    ),
    (
        "human",
        (
            "Question: {question}\n\n"
            "Route taken: {route} ({routing_reason})\n\n"
            "Retrieved Knowledge Documents:\n{vector_context}\n\n"
            "BigQuery SQL Result:\n{sql_context}"
        ),
    ),
])


class HybridGoldRag:
    """Orchestrates planning, BigQuery Vector Search, guarded Text-to-SQL, and grounded synthesis."""

    def __init__(
        self,
        cfg: RagConfig | None = None,
        *,
        llm: Any | None = None,
        vector_store: Any | None = None,
        bq_client: Any | None = None,
        k: int = 5,
        max_sql_retries: int = 1,
    ) -> None:
        from google.cloud import bigquery

        self.cfg = cfg or RagConfig.from_env()
        self.k = k
        self.max_sql_retries = max_sql_retries
        self.llm = llm or create_chat_model(self.cfg)
        self.bq_client = bq_client or bigquery.Client(project=self.cfg.project_id, location=self.cfg.bq_location)
        self.vector_store = vector_store or create_vector_store(self.cfg)
        self._schemas_cache: str | None = None

        self._plan_chain = _PLAN_PROMPT | self.llm.with_structured_output(RouteDecision)
        self._repair_chain = _SQL_REPAIR_PROMPT | self.llm.with_structured_output(SqlDraft)
        self._synth_chain = _SYNTHESIS_PROMPT | self.llm | RunnableLambda(extract_message_text)

    def _schemas(self) -> str:
        if self._schemas_cache is None:
            self._schemas_cache = get_table_schemas(self.bq_client, self.cfg)
        return self._schemas_cache

    def _retrieve(self, query: str, doc_type_filter: str, k: int) -> list[tuple[Document, float]]:
        bq_filter = None if doc_type_filter == "all" else {"doc_type": doc_type_filter}
        results = self.vector_store.similarity_search_with_score(query, filter=bq_filter, k=k)
        if not results and bq_filter is not None:
            results = self.vector_store.similarity_search_with_score(query, filter=None, k=k)
        return results

    def _sql_context_docs(self, question: str) -> list[Document]:
        docs: list[Document] = []
        seen: set[str] = set()
        for doc_type, limit in (("schema_guide", 2), ("gold_zone_dim", 2)):
            for doc, _score in self._retrieve(question, doc_type, limit):
                if doc.page_content not in seen:
                    seen.add(doc.page_content)
                    docs.append(doc)
        return docs

    def _execute_with_repair(
        self,
        question: str,
        initial_sql: str,
        schemas: str,
    ) -> tuple[SqlExecutionResult | None, str | None, str | None]:
        sql = initial_sql
        last_error: str | None = None

        for attempt in range(self.max_sql_retries + 1):
            try:
                result = execute_readonly_sql(self.bq_client, self.cfg, sql)
                return result, result.sql, None
            except Exception as exc:  # noqa: BLE001 - capture any SQL/BigQuery error for repair loop
                last_error = str(exc)
                if attempt == self.max_sql_retries:
                    break
                context_docs = self._sql_context_docs(question)
                context_text = "\n\n---\n\n".join(doc.page_content for doc in context_docs) or "None"
                repaired: SqlDraft = _invoke_with_retry(
                    self._repair_chain.invoke,
                    {
                        "dataset": self.cfg.bq_dataset,
                        "schemas": schemas,
                        "context": context_text,
                        "question": question,
                        "failed_sql": sql,
                        "error": last_error,
                    },
                )
                sql = repaired.sql
        return None, sql, last_error

    def retrieve_only(self, question: str, *, doc_type: str = "all", k: int | None = None) -> list[dict[str, Any]]:
        """Run BigQuery Vector Search directly without calling Gemini."""
        hits = self._retrieve(question, doc_type, k or self.k)
        return [
            {
                "doc_type": doc.metadata.get("doc_type", ""),
                "source": doc.metadata.get("source", ""),
                "month": doc.metadata.get("month", ""),
                "run_id": doc.metadata.get("run_id", ""),
                "score": round(float(score), 4),
                "content": doc.page_content,
            }
            for doc, score in hits
        ]

    def invoke(self, question: str, *, k: int | None = None) -> RagAnswer:
        """Plan retrieval/SQL, run BigQuery Vector Search and/or guarded SQL, and synthesize an answer."""
        top_k = k or self.k
        schemas = self._schemas()
        decision: RouteDecision = _invoke_with_retry(
            self._plan_chain.invoke,
            {"dataset": self.cfg.bq_dataset, "schemas": schemas, "question": question},
        )

        retrieved: list[tuple[Document, float]] = []
        if decision.route in ("vector", "hybrid"):
            retrieved = self._retrieve(
                decision.refined_search_query or question,
                decision.doc_type_filter,
                top_k,
            )

        sql_result: SqlExecutionResult | None = None
        sql_query: str | None = None
        sql_error: str | None = None
        if decision.route in ("sql", "hybrid"):
            if decision.sql:
                sql_result, sql_query, sql_error = self._execute_with_repair(question, decision.sql, schemas)
            else:
                sql_error = "Planner chose SQL route without generating a SQL query."

        vector_context = (
            "\n\n---\n\n".join(
                f"[{doc.metadata.get('doc_type', 'doc')} | score={score:.4f} | source={doc.metadata.get('source', '')}]\n"
                f"{doc.page_content}"
                for doc, score in retrieved
            )
            if retrieved
            else "No vector documents retrieved for this route."
        )

        if sql_result is not None:
            sql_context = (
                f"Executed SQL:\n{sql_result.sql}\n"
                f"Bytes processed: {sql_result.bytes_processed:,}; Returned rows: {sql_result.row_count}"
                f"{' (truncated)' if sql_result.truncated else ''}\n"
                f"Rows JSON:\n{json.dumps(sql_result.rows, indent=2)}"
            )
        elif sql_error:
            sql_context = f"SQL attempted:\n{sql_query}\nError: {sql_error}"
        else:
            sql_context = "SQL execution was not needed for this route."

        answer_text = _invoke_with_retry(
            self._synth_chain.invoke,
            {
                "question": question,
                "route": decision.route,
                "routing_reason": decision.reasoning,
                "vector_context": vector_context,
                "sql_context": sql_context,
            },
        )

        sources = [
            {
                "doc_type": doc.metadata.get("doc_type", ""),
                "source": doc.metadata.get("source", ""),
                "month": doc.metadata.get("month", ""),
                "run_id": doc.metadata.get("run_id", ""),
                "score": round(float(score), 4),
            }
            for doc, score in retrieved
        ]

        return RagAnswer(
            question=question,
            answer=answer_text.strip(),
            route=decision.route,
            routing_reason=decision.reasoning,
            sql_query=sql_query,
            sql_rows=sql_result.rows if sql_result else [],
            sql_bytes_processed=sql_result.bytes_processed if sql_result else 0,
            sql_error=sql_error,
            sources=sources,
            sql_queries=[sql_query] if (sql_result and sql_query) else [],
        )


def ask_rag(
    question: str,
    cfg: RagConfig | None = None,
    *,
    k: int = 5,
    mode: str = "agentic",
    max_steps: int = 6,
) -> RagAnswer:
    """Answer one question using the LangGraph Agentic RAG ('agentic') or single-pass router ('structured')."""
    if mode == "structured":
        return HybridGoldRag(cfg, k=k).invoke(question)
    from rag.agent import AgenticGoldRag

    return AgenticGoldRag(cfg, k=k, max_steps=max_steps).invoke(question)
