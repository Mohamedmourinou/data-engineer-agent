"""Application settings, read from environment variables and the `.env` file."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- LLM -------------------------------------------------------------------------
    # "<provider>:<model>", passed to langchain's init_chat_model.
    # Examples: cohere:command-a-03-2025, anthropic:claude-sonnet-5-5,
    #           openai:gpt-5, google_genai:gemini-2.5-flash, ollama:qwen3:8b
    llm_model: str = "cohere:command-a-03-2025"
    llm_temperature: float = 0.0
    # Optional cheaper/faster model for the supervisor's routing decisions.
    router_model: str | None = None

    # --- PostgreSQL ------------------------------------------------------------------
    postgres_host: str = "localhost"
    postgres_port: int = 5433
    postgres_user: str = "de_agent"
    postgres_password: SecretStr = SecretStr("de_agent")
    postgres_db: str = "shop"
    sql_max_rows: int = Field(default=200, ge=1, le=5000)
    sql_timeout_ms: int = Field(default=15_000, ge=100)

    # --- dbt -------------------------------------------------------------------------
    dbt_bin: str = "dbt"
    dbt_project_dir: Path = PROJECT_ROOT / "dbt_project"
    dbt_profiles_dir: Path = PROJECT_ROOT / "dbt_project"
    dbt_timeout_s: int = 600

    # --- Airflow ---------------------------------------------------------------------
    airflow_url: str = "http://localhost:8080"
    airflow_username: str = "admin"
    airflow_password: SecretStr = SecretStr("")

    # --- Agent -----------------------------------------------------------------------
    max_supervisor_hops: int = Field(default=6, ge=1)

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} dbname={self.postgres_db} "
            f"user={self.postgres_user} password={self.postgres_password.get_secret_value()}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
