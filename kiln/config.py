from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_prefix="KILN_",
        env_file=".env",
        extra="ignore",
    )

    database_url: str = "postgresql://kiln:kiln@localhost:5432/kiln"
    redis_url: str = "redis://localhost:6379/0"
    bootstrap_token: str = "kiln-dev-bootstrap-token"
    db_pool_min: int = 2
    db_pool_max: int = 16
    db_statement_cache_size: int = 1024
    max_payload_bytes: int = 262144
