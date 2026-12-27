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

    grpc_host: str = "0.0.0.0"
    grpc_port: int = 50051
    default_lease_s: int = 30
    claim_poll_interval_s: float = 1.0
    claim_max_wait_ms: int = 30000
    reaper_interval_s: float = 5.0
    reaper_batch_size: int = 1000
    promote_interval_s: float = 1.0
    promote_batch_size: int = 1000
    priority_aging_minutes: float = 0.0
    cron_interval_s: float = 1.0
    cron_batch_size: int = 100
    dag_advance_interval_s: float = 0.5
    dag_advance_batch_size: int = 50
    leader_lock_key: str = "kiln-scheduler"
    leader_retry_interval_s: float = 2.0
    idem_cleanup_interval_s: float = 3600.0
    idem_retention_days: int = 7
    idem_cleanup_batch_size: int = 1000
    auth_cache_ttl_s: float = 30.0
    auth_cache_max_size: int = 4096
    api_key_touch_interval_s: float = 60.0
    rate_limit_enabled: bool = True
    rate_limit_local_fallback: bool = True

    log_json: bool = True
    log_level: str = "INFO"
    metrics_enabled: bool = True
    metrics_port_dispatch: int = 9101
    metrics_port_scheduler: int = 9102
    event_loop_lag_interval_s: float = 0.5
    otel_enabled: bool = False
    otel_exporter_otlp_endpoint: str = "http://localhost:4317"
    otel_service_name: str = "kiln"
