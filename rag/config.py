"""Configuration for the NYC Taxi Gold Hybrid RAG pipeline."""
from __future__ import annotations

import os
from dataclasses import dataclass

DEFAULT_PROJECT_ID = "project-d744f265-a9df-4eb3-b93"
DEFAULT_BUCKET = "nyc_taxi_51124112026"
DEFAULT_LAKE_PREFIX = "medallion"
DEFAULT_BQ_DATASET = "nyc_taxi_rag"
DEFAULT_BQ_LOCATION = "asia-south1"
DEFAULT_LLM_MODEL = "gemini-3.8-flash"
DEFAULT_AI_STUDIO_MODEL = "gemini-2.5-flash"
DEFAULT_OPENROUTER_MODEL = "openai/gpt-4o-mini"
DEFAULT_OPENROUTER_BASE_URL = "https://openrouter.ai/api/v1"
DEFAULT_LLM_LOCATION = "global"
DEFAULT_EMBEDDING_MODEL = "text-embedding-005"
DEFAULT_EMBEDDING_LOCATION = "us-central1"
DEFAULT_EMBEDDING_DIMENSION = 768
DEFAULT_VECTOR_TABLE = "rag_knowledge_base"
DEFAULT_MAX_BYTES_BILLED = 5 * 1024 * 1024 * 1024  # 5 GiB scan safety cap


@dataclass(frozen=True)
class RagConfig:
    """Resolved GCP, BigQuery, vector store, and LLM provider settings for the RAG pipeline."""

    project_id: str = DEFAULT_PROJECT_ID
    bucket: str = DEFAULT_BUCKET
    lake_prefix: str = DEFAULT_LAKE_PREFIX
    bq_dataset: str = DEFAULT_BQ_DATASET
    bq_location: str = DEFAULT_BQ_LOCATION
    llm_provider: str = "vertex"
    llm_model: str = DEFAULT_LLM_MODEL
    llm_location: str = DEFAULT_LLM_LOCATION
    embedding_model: str = DEFAULT_EMBEDDING_MODEL
    embedding_location: str = DEFAULT_EMBEDDING_LOCATION
    embedding_dimension: int = DEFAULT_EMBEDDING_DIMENSION
    vector_table: str = DEFAULT_VECTOR_TABLE
    max_bytes_billed: int = DEFAULT_MAX_BYTES_BILLED
    use_vertexai: bool = True
    gemini_api_key: str | None = None
    openrouter_api_key: str | None = None
    openrouter_base_url: str = DEFAULT_OPENROUTER_BASE_URL

    @classmethod
    def from_env(cls) -> RagConfig:
        """Load configuration from environment variables with OpenRouter/Gemini/Vertex auto-detection."""
        bucket = os.environ.get("NYC_TAXI_BUCKET") or os.environ.get("GCS_BUCKET", DEFAULT_BUCKET)
        openrouter_key = os.environ.get("OPENROUTER_API_KEY") or None
        gemini_key = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY") or None
        explicit_provider = (os.environ.get("RAG_LLM_PROVIDER") or "").strip().lower()
        raw_vertex = os.environ.get("RAG_USE_VERTEXAI")

        if explicit_provider in {"openrouter", "gemini", "vertex"}:
            provider = explicit_provider
        elif raw_vertex is not None:
            use_v = raw_vertex.strip().lower() in {"1", "true", "yes"}
            provider = "vertex" if use_v else ("openrouter" if openrouter_key else "gemini")
        elif openrouter_key:
            provider = "openrouter"
        elif gemini_key:
            provider = "gemini"
        else:
            provider = "vertex"

        use_vertexai = provider == "vertex"
        default_model = {
            "openrouter": DEFAULT_OPENROUTER_MODEL,
            "gemini": DEFAULT_AI_STUDIO_MODEL,
            "vertex": DEFAULT_LLM_MODEL,
        }[provider]

        return cls(
            project_id=os.environ.get("GCP_PROJECT_ID", DEFAULT_PROJECT_ID),
            bucket=bucket,
            lake_prefix=os.environ.get("GCS_LAKE_PREFIX", DEFAULT_LAKE_PREFIX).strip("/"),
            bq_dataset=os.environ.get("BQ_RAG_DATASET", DEFAULT_BQ_DATASET),
            bq_location=os.environ.get("BQ_LOCATION", os.environ.get("DATAPROC_REGION", DEFAULT_BQ_LOCATION)),
            llm_provider=provider,
            llm_model=os.environ.get("RAG_LLM_MODEL") or os.environ.get("GEMINI_MODEL", default_model),
            llm_location=os.environ.get("RAG_LLM_LOCATION", os.environ.get("GOOGLE_CLOUD_LOCATION", DEFAULT_LLM_LOCATION)),
            embedding_model=os.environ.get("RAG_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL),
            embedding_location=os.environ.get("RAG_EMBEDDING_LOCATION", DEFAULT_EMBEDDING_LOCATION),
            embedding_dimension=int(os.environ.get("RAG_EMBEDDING_DIMENSION", DEFAULT_EMBEDDING_DIMENSION)),
            vector_table=os.environ.get("BQ_RAG_VECTOR_TABLE", DEFAULT_VECTOR_TABLE),
            max_bytes_billed=int(os.environ.get("RAG_MAX_BYTES_BILLED", DEFAULT_MAX_BYTES_BILLED)),
            use_vertexai=use_vertexai,
            gemini_api_key=gemini_key,
            openrouter_api_key=openrouter_key,
            openrouter_base_url=os.environ.get("OPENROUTER_BASE_URL", DEFAULT_OPENROUTER_BASE_URL),
        )

    @property
    def gold_zones_prefix(self) -> str:
        return f"{self.lake_prefix}/gold/gld_dim_taxi_zones"

    @property
    def gold_trips_prefix(self) -> str:
        return f"{self.lake_prefix}/gold/gld_fact_trips"

    @property
    def reports_prefix(self) -> str:
        return f"{self.lake_prefix}/reports"

    @property
    def gold_zones_uri(self) -> str:
        return f"gs://{self.bucket}/{self.gold_zones_prefix}/*.parquet"

    @property
    def gold_trips_uri_prefix(self) -> str:
        return f"gs://{self.bucket}/{self.gold_trips_prefix}/"

    @property
    def gold_trips_uri(self) -> str:
        return f"gs://{self.bucket}/{self.gold_trips_prefix}/*.parquet"

    @property
    def full_dataset_id(self) -> str:
        return f"{self.project_id}.{self.bq_dataset}"

    @property
    def fact_table_id(self) -> str:
        return f"{self.full_dataset_id}.gld_fact_trips"

    @property
    def dim_zones_table_id(self) -> str:
        return f"{self.full_dataset_id}.gld_dim_taxi_zones"

    @property
    def summary_table_id(self) -> str:
        return f"{self.full_dataset_id}.gld_monthly_summary"

    @property
    def vector_table_id(self) -> str:
        return f"{self.full_dataset_id}.{self.vector_table}"
