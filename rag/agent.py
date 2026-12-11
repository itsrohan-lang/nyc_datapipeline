"""LangGraph ReAct Agentic RAG over promoted NYC Taxi Gold tables and BigQuery Vector Search."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Annotated, Any, TypedDict

from langchain_core.messages import AIMessage, AnyMessage, HumanMessage, SystemMessage
from langchain_core.tools import BaseTool, tool
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode, tools_condition

from rag.bq_tables import execute_readonly_sql, get_table_schemas
from rag.chain import (
    RagAnswer,
    _invoke_with_retry,
    create_chat_model,
    extract_message_text,
)
from rag.config import RagConfig
from rag.ingest import create_vector_store

VALID_DOC_TYPES = {"all", "gold_monthly_borough", "gold_zone_dim", "run_report", "schema_guide"}

_AGENT_SYSTEM_PROMPT = (
    "You are an autonomous Agentic RAG analyst for the NYC Yellow Taxi Gold Medallion pipeline on GCP.\n"
    "You have read-only tools over promoted Gold BigQuery tables and the BigQuery Vector Search knowledge base:\n"
    "- `search_gold_knowledge(query, doc_type, k)`: semantic search over `gold_monthly_borough` summaries (2019-2026), "
    "`gold_zone_dim` (265 NYC TLC zones), `run_report` (pipeline runs, keep_ratio, silver_rejections, quality gates, schema drift), "
    "and `schema_guide` (table guides + SQL examples).\n"
    "- `list_taxi_zones(borough, search_term)`: lookup exact `location_id`, `borough`, `zone`, and `service_zone` values.\n"
    "- `get_gold_table_schemas()`: inspect live BigQuery schemas.\n"
    "- `run_gold_sql(sql)`: run guarded read-only BigQuery GoogleSQL (single SELECT/WITH, max 5 GiB scan, max 50 rows).\n\n"
    "Tables in `nyc_taxi_rag`:\n"
    "- `gld_monthly_summary` (grain: ONE row per trip_month, pickup_borough, pickup_zone, dropoff_borough, dropoff_zone): "
    "trip_month, trip_year, pickup_borough, pickup_zone, dropoff_borough, dropoff_zone, trip_count, total_revenue, total_fare, "
    "total_tip, total_distance_miles, total_duration_minutes, tip_pct_count, avg_distance_miles, avg_duration_minutes, "
    "avg_fare_amount, avg_tip_percentage.\n"
    "- `gld_dim_taxi_zones`: location_id, borough, zone, service_zone.\n"
    "- `gld_fact_trips` (partitioned by pickup_date): trip_id, pickup_date, pickup_at, dropoff_at, vendor_id, passenger_count, "
    "trip_distance_miles, trip_duration_minutes, payment_type_id, fare_amount, tip_amount, total_amount, pickup_borough, "
    "pickup_zone, dropoff_borough, dropoff_zone, tip_percentage.\n\n"
    "Strategy:\n"
    "1. Call tools before answering—never guess numbers, zone names, or run metrics.\n"
    "2. For run-report, quality-gate, or broad overview questions, call `search_gold_knowledge`.\n"
    "3. Before writing SQL with zone names, verify exact zone spellings with `list_taxi_zones`.\n"
    "4. Prefer `gld_monthly_summary` for monthly/yearly/borough/zone metrics. Because its grain includes dropoff_zone and "
    "trip_month, ALWAYS aggregate with SUM/GROUP BY (never omit GROUP BY when summing across months or dropoffs):\n"
    "   - trips: SUM(trip_count)\n"
    "   - avg_fare_amount: ROUND(SUM(total_fare) / NULLIF(SUM(trip_count), 0), 2)\n"
    "   - avg_distance_miles: ROUND(SUM(total_distance_miles) / NULLIF(SUM(trip_count), 0), 2)\n"
    "   - avg_duration_minutes: ROUND(SUM(total_duration_minutes) / NULLIF(SUM(trip_count), 0), 2)\n"
    "   - weighted_tip_percentage: ROUND(SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0), 2)\n"
    "5. Use `gld_fact_trips` ONLY for exact `pickup_date`, hour-of-day, `vendor_id`, `payment_type_id`, or `passenger_count`, "
    "always filtering `pickup_date` (`WHERE pickup_date BETWEEN DATE '...' AND DATE '...'`).\n"
    "6. If `run_gold_sql` returns an error, inspect the error and fix your SQL in a follow-up tool call.\n"
    "7. Synthesize the final answer strictly from observed tool outputs, citing exact figures, zones, dates, and run IDs."
)


class RagAgentState(TypedDict):
    """LangGraph conversation and step-budget state."""

    messages: Annotated[list[AnyMessage], add_messages]
    steps: int


@dataclass
class _RunTrace:
    """Per-invocation trace collecting tool calls, SQL runs, and vector sources."""

    tool_trace: list[dict[str, Any]] = field(default_factory=list)
    sql_runs: list[dict[str, Any]] = field(default_factory=list)
    last_sql_error: str | None = None
    sources: list[dict[str, Any]] = field(default_factory=list)
    _seen_sources: set[tuple[str, str, str, str]] = field(default_factory=set)

    def add_source(self, doc: Any, score: float) -> None:
        meta = doc.metadata or {}
        key = (
            str(meta.get("doc_type", "")),
            str(meta.get("source", "")),
            str(meta.get("month", "")),
            str(meta.get("run_id", "")),
        )
        if key in self._seen_sources:
            return
        self._seen_sources.add(key)
        self.sources.append({
            "doc_type": key[0],
            "source": key[1],
            "month": key[2],
            "run_id": key[3],
            "score": round(float(score), 4),
        })


class AgenticGoldRag:
    """Multi-step LangGraph ReAct RAG agent over BigQuery Vector Search and BigQuery Gold tables."""

    def __init__(
        self,
        cfg: RagConfig | None = None,
        *,
        llm: Any | None = None,
        vector_store: Any | None = None,
        bq_client: Any | None = None,
        k: int = 5,
        max_steps: int = 6,
    ) -> None:
        from google.cloud import bigquery

        self.cfg = cfg or RagConfig.from_env()
        self.k = k
        self.max_steps = max(2, max_steps)
        self.llm = llm or create_chat_model(self.cfg)
        self.bq_client = bq_client or bigquery.Client(project=self.cfg.project_id, location=self.cfg.bq_location)
        self.vector_store = vector_store or create_vector_store(self.cfg)
        self._schemas_cache: str | None = None
        self._zones_cache: list[dict[str, Any]] | None = None

    def _schemas(self) -> str:
        if self._schemas_cache is None:
            self._schemas_cache = get_table_schemas(self.bq_client, self.cfg)
        return self._schemas_cache

    def _zones(self) -> list[dict[str, Any]]:
        if self._zones_cache is None:
            res = execute_readonly_sql(
                self.bq_client,
                self.cfg,
                "SELECT location_id, borough, zone, service_zone FROM gld_dim_taxi_zones ORDER BY borough, zone",
                max_rows=300,
            )
            self._zones_cache = res.rows
        return self._zones_cache

    def _retrieve(self, query: str, doc_type: str, k: int) -> list[tuple[Any, float]]:
        clean_type = doc_type if doc_type in VALID_DOC_TYPES else "all"
        bq_filter = None if clean_type == "all" else {"doc_type": clean_type}
        results = self.vector_store.similarity_search_with_score(query, filter=bq_filter, k=k)
        if not results and bq_filter is not None:
            results = self.vector_store.similarity_search_with_score(query, filter=None, k=k)
        return results

    def retrieve_only(self, question: str, *, doc_type: str = "all", k: int | None = None) -> list[dict[str, Any]]:
        """Run BigQuery Vector Search directly without calling the LLM."""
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

    def _build_tools(self, trace: _RunTrace) -> list[BaseTool]:
        @tool
        def search_gold_knowledge(query: str, doc_type: str = "all", k: int = 5) -> str:
            """Search BigQuery Vector Search (`rag_knowledge_base`) for Gold monthly/annual summaries, zones, run reports, or SQL guides."""
            limit = max(1, min(int(k), 10))
            hits = self._retrieve(query, doc_type, limit)
            trace.tool_trace.append({
                "tool": "search_gold_knowledge",
                "query": query,
                "doc_type": doc_type,
                "hits": len(hits),
            })
            if not hits:
                return "No matching documents found."
            blocks = []
            for doc, score in hits:
                trace.add_source(doc, score)
                meta = doc.metadata or {}
                label = meta.get("month") or meta.get("run_id") or meta.get("source") or ""
                blocks.append(f"[{meta.get('doc_type', 'doc')} | {label} | score={score:.4f}]\n{doc.page_content}")
            return "\n\n---\n\n".join(blocks)

        @tool
        def list_taxi_zones(borough: str = "", search_term: str = "") -> str:
            """Look up exact NYC TLC taxi zone names, boroughs, and location_ids from `gld_dim_taxi_zones`."""
            zones = self._zones()
            b_needle = borough.strip().lower()
            s_needle = search_term.strip().lower()
            matched = [
                z
                for z in zones
                if (not b_needle or b_needle in str(z.get("borough", "")).lower())
                and (not s_needle or s_needle in str(z.get("zone", "")).lower())
            ]
            trace.tool_trace.append({
                "tool": "list_taxi_zones",
                "borough": borough,
                "search_term": search_term,
                "matches": len(matched),
            })
            return json.dumps(matched[:40], indent=2)

        @tool
        def get_gold_table_schemas() -> str:
            """Inspect live BigQuery schemas for `gld_monthly_summary`, `gld_dim_taxi_zones`, and `gld_fact_trips`."""
            trace.tool_trace.append({"tool": "get_gold_table_schemas"})
            return self._schemas()

        @tool
        def run_gold_sql(sql: str) -> str:
            """Execute ONE read-only BigQuery SELECT/WITH query against `nyc_taxi_rag` (dry-run capped at 5 GiB, max 50 rows)."""
            try:
                res = execute_readonly_sql(self.bq_client, self.cfg, sql, max_rows=50)
            except Exception as exc:  # noqa: BLE001 - feed guardrail/SQL error back to the agent so it can self-correct
                err = str(exc)
                trace.last_sql_error = err
                trace.tool_trace.append({"tool": "run_gold_sql", "sql": sql, "error": err})
                return json.dumps({
                    "error": err,
                    "hint": (
                        "Revise the SQL to be a single read-only SELECT/WITH over nyc_taxi_rag tables, "
                        "use gld_monthly_summary when possible, or add a pickup_date filter on gld_fact_trips."
                    ),
                })

            trace.last_sql_error = None
            trace.sql_runs.append({
                "sql": res.sql,
                "rows": res.rows,
                "row_count": res.row_count,
                "bytes_processed": res.bytes_processed,
                "truncated": res.truncated,
            })
            trace.tool_trace.append({
                "tool": "run_gold_sql",
                "sql": res.sql,
                "row_count": res.row_count,
                "bytes_processed": res.bytes_processed,
            })
            return json.dumps({
                "sql": res.sql,
                "bytes_processed": res.bytes_processed,
                "row_count": res.row_count,
                "truncated": res.truncated,
                "rows": res.rows,
            }, indent=2)

        return [search_gold_knowledge, list_taxi_zones, get_gold_table_schemas, run_gold_sql]

    def _compile_graph(self, tools: list[BaseTool]):
        llm_with_tools = self.llm.bind_tools(tools)

        def agent_node(state: RagAgentState) -> dict[str, Any]:
            step = int(state.get("steps", 0))
            if step >= self.max_steps:
                # Step budget reached: force a final grounded synthesis without exposing tools.
                final_prompt = [
                    *state["messages"],
                    HumanMessage(
                        content=(
                            "Tool step budget reached. Provide the best final grounded answer using only "
                            "the evidence already gathered above, and note any remaining gaps."
                        )
                    ),
                ]
                reply = _invoke_with_retry(self.llm.invoke, final_prompt)
                return {"messages": [reply], "steps": step + 1}

            reply = _invoke_with_retry(llm_with_tools.invoke, state["messages"])
            return {"messages": [reply], "steps": step + 1}

        builder = StateGraph(RagAgentState)
        builder.add_node("agent", agent_node)
        builder.add_node("tools", ToolNode(tools))
        builder.add_edge(START, "agent")
        builder.add_conditional_edges("agent", tools_condition, {"tools": "tools", END: END})
        builder.add_edge("tools", "agent")
        return builder.compile()

    def invoke(self, question: str, *, k: int | None = None) -> RagAnswer:
        """Execute a bounded LangGraph ReAct loop and return a RagAnswer with full tool trace."""
        trace = _RunTrace()
        tools = self._build_tools(trace)
        graph = self._compile_graph(tools)

        sys_msg = SystemMessage(content=f"{_AGENT_SYSTEM_PROMPT}\nDefault search top-k: {k or self.k}.")
        result = graph.invoke(
            {"messages": [sys_msg, HumanMessage(content=question)], "steps": 0},
            config={"recursion_limit": (self.max_steps * 2) + 4},
        )

        final_text = ""
        for msg in reversed(result.get("messages", [])):
            if isinstance(msg, AIMessage) and not getattr(msg, "tool_calls", None):
                final_text = extract_message_text(msg).strip()
                break
        if not final_text and result.get("messages"):
            final_text = extract_message_text(result["messages"][-1]).strip()

        used_vector = any(item["tool"] == "search_gold_knowledge" for item in trace.tool_trace)
        used_sql = bool(trace.sql_runs) or any(item["tool"] == "run_gold_sql" for item in trace.tool_trace)
        if used_vector and used_sql:
            route = "agentic:hybrid"
        elif used_sql:
            route = "agentic:sql"
        elif used_vector:
            route = "agentic:vector"
        else:
            route = "agentic:direct"

        tool_names = " -> ".join(item["tool"] for item in trace.tool_trace) or "none"
        last_sql = trace.sql_runs[-1] if trace.sql_runs else None
        total_bytes = sum(int(run["bytes_processed"]) for run in trace.sql_runs)

        return RagAnswer(
            question=question,
            answer=final_text,
            route=route,
            routing_reason=f"LangGraph ReAct ({len(trace.tool_trace)} tool call(s): {tool_names})",
            sql_query=last_sql["sql"] if last_sql else None,
            sql_rows=last_sql["rows"] if last_sql else [],
            sql_bytes_processed=total_bytes,
            sql_error=trace.last_sql_error if not trace.sql_runs else None,
            sources=trace.sources,
            tool_trace=trace.tool_trace,
            sql_queries=[run["sql"] for run in trace.sql_runs],
        )
