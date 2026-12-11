"""Ingest Gold tables, monthly summaries, and run reports into BigQuery Vector Search."""
from __future__ import annotations

import time
from typing import Any

from langchain_core.documents import Document

from rag.bq_tables import (
    ensure_dataset,
    refresh_monthly_summary_table,
    sync_gold_external_tables,
    verify_promoted_gold_ready,
)
from rag.config import RagConfig
from rag.documents import DOCUMENT_EXTRA_FIELDS, build_all_documents

EMBED_BATCH_SIZE = 50


def create_embeddings(cfg: RagConfig) -> Any:
    """Instantiate Vertex AI text embeddings for BigQuery Vector Search."""
    from langchain_google_genai import GoogleGenerativeAIEmbeddings

    return GoogleGenerativeAIEmbeddings(
        model=cfg.embedding_model,
        vertexai=True,
        project=cfg.project_id,
        location=cfg.embedding_location,
    )


def create_vector_store(
    cfg: RagConfig,
    embeddings: Any | None = None,
) -> Any:
    """Connect to BigQueryVectorStore using cfg.bq_dataset as temp dataset to avoid extra dataset creation."""
    from langchain_google_community import BigQueryVectorStore

    emb = embeddings or create_embeddings(cfg)
    return BigQueryVectorStore(
        project_id=cfg.project_id,
        dataset_name=cfg.bq_dataset,
        table_name=cfg.vector_table,
        temp_dataset_name=cfg.bq_dataset,
        location=cfg.bq_location,
        embedding=emb,
        embedding_dimension=cfg.embedding_dimension,
        distance_type="COSINE",
        extra_fields=dict(DOCUMENT_EXTRA_FIELDS),
    )


def recreate_vector_table(bq_client: Any, cfg: RagConfig) -> None:
    """Drop and recreate the vector table with explicit typed schema for idempotent refreshes."""
    from google.cloud import bigquery

    ensure_dataset(bq_client, cfg)
    bq_client.delete_table(cfg.vector_table_id, not_found_ok=True)
    schema = [
        bigquery.SchemaField("doc_id", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("content", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("embedding", "FLOAT64", mode="REPEATED"),
        *(
            bigquery.SchemaField(name, dtype, mode="NULLABLE")
            for name, dtype in DOCUMENT_EXTRA_FIELDS.items()
        ),
    ]
    table = bigquery.Table(cfg.vector_table_id, schema=schema)
    table.description = "Vector search index of Gold summaries, zones, run reports, and SQL guides."
    bq_client.create_table(table)


def _clean_metadata(doc: Document) -> dict[str, str]:
    """Normalize metadata to non-None strings matching DOCUMENT_EXTRA_FIELDS."""
    meta = doc.metadata or {}
    return {field: str(meta.get(field) or "") for field in DOCUMENT_EXTRA_FIELDS}


def _embed_with_retry(embeddings: Any, texts: list[str], attempts: int = 5) -> list[list[float]]:
    """Embed a document batch with exponential backoff on transient quota/availability errors."""
    for attempt in range(attempts):
        try:
            return embeddings.embed_documents(texts)
        except Exception as exc:
            msg = str(exc).lower()
            retryable = any(code in msg for code in ("429", "403", "resource_exhausted", "unavailable"))
            if not retryable or attempt == attempts - 1:
                raise
            time.sleep(2 ** (attempt + 1))
    raise AssertionError("unreachable")


def ingest_pipeline(
    cfg: RagConfig | None = None,
    *,
    skip_bq_sync: bool = False,
    bq_client: Any | None = None,
    storage_client: Any | None = None,
    embeddings: Any | None = None,
    vector_store: Any | None = None,
) -> dict[str, Any]:
    """Verify promoted Gold, sync BigQuery Gold tables, and rebuild BigQueryVectorStore."""
    from google.cloud import bigquery, storage

    cfg = cfg or RagConfig.from_env()
    sc = storage_client or storage.Client(project=cfg.project_id)
    bq = bq_client or bigquery.Client(project=cfg.project_id, location=cfg.bq_location)

    verify_promoted_gold_ready(sc, cfg)

    summary_rows: int | None = None
    if not skip_bq_sync:
        sync_gold_external_tables(bq, cfg)
        summary_rows = refresh_monthly_summary_table(bq, cfg)

    docs = build_all_documents(bq, sc, cfg)
    emb = embeddings or create_embeddings(cfg)
    recreate_vector_table(bq, cfg)
    store = vector_store or create_vector_store(cfg, embeddings=emb)

    for start in range(0, len(docs), EMBED_BATCH_SIZE):
        batch = docs[start : start + EMBED_BATCH_SIZE]
        texts = [d.page_content for d in batch]
        metadatas = [_clean_metadata(d) for d in batch]
        vectors = _embed_with_retry(emb, texts)
        store.add_texts_with_embeddings(texts=texts, embs=vectors, metadatas=metadatas)

    counts_by_type: dict[str, int] = {}
    for doc in docs:
        kind = str((doc.metadata or {}).get("doc_type") or "unknown")
        counts_by_type[kind] = counts_by_type.get(kind, 0) + 1

    return {
        "project_id": cfg.project_id,
        "dataset": cfg.bq_dataset,
        "location": cfg.bq_location,
        "summary_rows": summary_rows,
        "documents_indexed": len(docs),
        "documents_by_type": counts_by_type,
        "vector_table": cfg.vector_table_id,
    }
