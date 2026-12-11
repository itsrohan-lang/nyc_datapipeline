"""CLI entrypoint for ingesting and querying the NYC Taxi Gold Agentic/Hybrid RAG pipeline."""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from rag.agent import AgenticGoldRag
from rag.chain import HybridGoldRag
from rag.config import RagConfig
from rag.ingest import ingest_pipeline


def build_parser() -> argparse.ArgumentParser:
    """Build CLI subcommands for ingest, one-shot query, and interactive chat."""
    parser = argparse.ArgumentParser(description="NYC Taxi Gold Agentic RAG CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest_cmd = sub.add_parser("ingest", help="Sync BigQuery Gold tables and rebuild vector store")
    ingest_cmd.add_argument(
        "--skip-bq-sync",
        action="store_true",
        help="Skip recreating BigQuery external/summary tables and only rebuild vector embeddings",
    )

    query_cmd = sub.add_parser("query", help="Ask a single question against the Agentic/Hybrid RAG pipeline")
    query_cmd.add_argument("question", help="Natural language question")
    query_cmd.add_argument("--k", type=int, default=5, help="Top-k documents to retrieve")
    query_cmd.add_argument(
        "--mode",
        choices=["agentic", "structured"],
        default="agentic",
        help="Execution mode: multi-step LangGraph ReAct agent ('agentic') or single-pass router ('structured')",
    )
    query_cmd.add_argument("--max-steps", type=int, default=6, help="Max LangGraph agent reasoning steps")
    query_cmd.add_argument(
        "--retrieve-only",
        action="store_true",
        help="Return top BigQuery Vector Search hits without calling the LLM",
    )
    query_cmd.add_argument("--json", action="store_true", dest="as_json", help="Emit full JSON output")

    chat_cmd = sub.add_parser("chat", help="Interactive Q&A loop over the Gold Agentic/Hybrid RAG pipeline")
    chat_cmd.add_argument("--k", type=int, default=5, help="Top-k documents to retrieve")
    chat_cmd.add_argument("--mode", choices=["agentic", "structured"], default="agentic")
    chat_cmd.add_argument("--max-steps", type=int, default=6, help="Max LangGraph agent reasoning steps")
    return parser


def _print_answer(result: Any, *, as_json: bool = False) -> None:
    if as_json:
        print(json.dumps(result.to_dict(), indent=2))
        return
    print(f"[route={result.route}] {result.routing_reason}\n")
    print(result.answer)
    queries = getattr(result, "sql_queries", None) or ([result.sql_query] if result.sql_query else [])
    if queries:
        print(f"\n--- SQL ({len(queries)} query/queries, {result.sql_bytes_processed:,} bytes) ---")
        for idx, query in enumerate(queries, start=1):
            prefix = f"[{idx}] " if len(queries) > 1 else ""
            print(f"{prefix}{query}")
    if result.sql_error:
        print(f"\n[SQL error] {result.sql_error}", file=sys.stderr)
    if result.sources:
        src_labels = [
            f"{s['doc_type']}({s.get('month') or s.get('run_id') or s['source']}, score={s['score']})"
            for s in result.sources
        ]
        print("\n--- Sources ---\n" + "\n".join(f"- {item}" for item in src_labels))


def _print_retrieval_hits(hits: list[dict], *, as_json: bool = False) -> None:
    if as_json:
        print(json.dumps(hits, indent=2))
        return
    for idx, hit in enumerate(hits, start=1):
        label = hit.get("month") or hit.get("run_id") or hit.get("source")
        print(f"=== Hit {idx}: {hit['doc_type']} ({label}, score={hit['score']}) ===")
        print(hit["content"])
        print()


def _is_vertex_billing_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "403" in msg and ("permission_denied" in msg or "paid billing account" in msg)


def _handle_llm_error(rag: Any, question: str, exc: Exception, *, k: int, as_json: bool) -> int:
    if not _is_vertex_billing_error(exc):
        raise exc
    print(
        "\n[Vertex AI 403] Gemini generation on Vertex AI returned PERMISSION_DENIED "
        "(GCP Free Trial / regional capacity restriction on Gemini chat models).\n"
        "BigQuery Gold tables and BigQuery Vector Search are still available. Showing top retrieved documents:\n",
        file=sys.stderr,
    )
    _print_retrieval_hits(rag.retrieve_only(question, k=k), as_json=as_json)
    print(
        "To enable full LLM synthesis + Text-to-SQL:\n"
        "  1) Set OPENROUTER_API_KEY or GEMINI_API_KEY in .env (keeps BigQuery + GCS on GCP), OR\n"
        "  2) Upgrade the GCP billing account out of Free Trial (or retry after Vertex global capacity clears).",
        file=sys.stderr,
    )
    return 1


def _build_runner(cfg: RagConfig, *, mode: str, k: int, max_steps: int) -> Any:
    if mode == "structured":
        return HybridGoldRag(cfg, k=k)
    return AgenticGoldRag(cfg, k=k, max_steps=max_steps)


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for ingest, query, and chat modes."""
    args = build_parser().parse_args(argv)
    cfg = RagConfig.from_env()

    if args.command == "ingest":
        summary = ingest_pipeline(cfg, skip_bq_sync=args.skip_bq_sync)
        print(json.dumps(summary, indent=2))
        return

    rag = _build_runner(cfg, mode=args.mode, k=args.k, max_steps=args.max_steps)
    if args.command == "query":
        if args.retrieve_only:
            _print_retrieval_hits(rag.retrieve_only(args.question, k=args.k), as_json=args.as_json)
            return
        try:
            result = rag.invoke(args.question, k=args.k)
        except Exception as exc:  # noqa: BLE001 - present actionable billing/fallback output cleanly
            raise SystemExit(_handle_llm_error(rag, args.question, exc, k=args.k, as_json=args.as_json)) from None
        _print_answer(result, as_json=args.as_json)
        return

    if args.command == "chat":
        print(f"NYC Taxi Gold RAG chat (mode={args.mode}; type 'exit' or 'quit' to stop)")
        while True:
            try:
                question = input("\n> ").strip()
            except EOFError:
                break
            if not question or question.lower() in {"exit", "quit"}:
                break
            try:
                _print_answer(rag.invoke(question, k=args.k))
            except Exception as exc:  # noqa: BLE001 - keep interactive chat session alive with fallback hits
                _handle_llm_error(rag, question, exc, k=args.k, as_json=False)


if __name__ == "__main__":
    main()
