"""Worker settings read from environment variables (same style as the gateway's)."""

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class WorkerSettings:
    database_url: str
    redis_url: str
    models_config: Path
    migrations_dir: Path
    scheduler_mode: str
    lease_s: float
    reaper_interval_s: float
    item_concurrency: int
    default_max_tokens: int
    connect_timeout_s: float
    total_timeout_s: float
    max_retries: int

    @classmethod
    def from_env(cls) -> "WorkerSettings":
        mode = os.getenv("SCHEDULER_MODE", "fair").lower()
        if mode not in ("fair", "fifo"):
            raise RuntimeError("SCHEDULER_MODE must be 'fair' or 'fifo'")
        return cls(
            database_url=os.getenv(
                "DATABASE_URL", "postgresql://sluice:sluice@localhost:5432/sluice"
            ),
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            models_config=Path(
                os.getenv("MODELS_CONFIG", str(PROJECT_ROOT / "config" / "models.yaml"))
            ),
            migrations_dir=Path(os.getenv("MIGRATIONS_DIR", str(PROJECT_ROOT / "migrations"))),
            scheduler_mode=mode,
            lease_s=float(os.getenv("LEASE_SECONDS", "20")),
            reaper_interval_s=float(os.getenv("REAPER_INTERVAL_SECONDS", "5")),
            item_concurrency=int(os.getenv("ITEM_CONCURRENCY", "4")),
            default_max_tokens=int(os.getenv("DEFAULT_MAX_TOKENS", "256")),
            connect_timeout_s=float(os.getenv("PROVIDER_CONNECT_TIMEOUT_S", "2")),
            total_timeout_s=float(os.getenv("PROVIDER_TOTAL_TIMEOUT_S", "30")),
            max_retries=int(os.getenv("PROVIDER_MAX_RETRIES", "2")),
        )
