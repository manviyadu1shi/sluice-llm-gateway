"""Gateway settings read from environment variables.

A plain frozen dataclass keeps this dependency-free and makes every setting
visible in one place. Defaults match the docker-compose setup.
"""

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Settings:
    database_url: str
    redis_url: str
    admin_api_key: str
    models_config: Path
    migrations_dir: Path
    connect_timeout_s: float
    total_timeout_s: float
    max_retries: int
    limiter_fail_mode: str
    default_max_tokens: int
    cache_ttl_s: int
    semantic_cache: bool
    semantic_threshold: float
    embeddings_url: str

    @classmethod
    def from_env(cls) -> "Settings":
        admin_key = os.getenv("ADMIN_API_KEY", "")
        if not admin_key:
            raise RuntimeError("ADMIN_API_KEY must be set")
        fail_mode = os.getenv("LIMITER_FAIL_MODE", "open").lower()
        if fail_mode not in ("open", "closed"):
            raise RuntimeError("LIMITER_FAIL_MODE must be 'open' or 'closed'")
        return cls(
            database_url=os.getenv(
                "DATABASE_URL", "postgresql://sluice:sluice@localhost:5432/sluice"
            ),
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            admin_api_key=admin_key,
            models_config=Path(
                os.getenv("MODELS_CONFIG", str(PROJECT_ROOT / "config" / "models.yaml"))
            ),
            migrations_dir=Path(os.getenv("MIGRATIONS_DIR", str(PROJECT_ROOT / "migrations"))),
            connect_timeout_s=float(os.getenv("PROVIDER_CONNECT_TIMEOUT_S", "2")),
            total_timeout_s=float(os.getenv("PROVIDER_TOTAL_TIMEOUT_S", "30")),
            max_retries=int(os.getenv("PROVIDER_MAX_RETRIES", "2")),
            limiter_fail_mode=fail_mode,
            default_max_tokens=int(os.getenv("DEFAULT_MAX_TOKENS", "256")),
            cache_ttl_s=int(os.getenv("CACHE_TTL_S", "3600")),
            semantic_cache=os.getenv("SEMANTIC_CACHE", "false").lower() in ("1", "true", "yes"),
            semantic_threshold=float(os.getenv("SEMANTIC_THRESHOLD", "0.95")),
            embeddings_url=os.getenv("OLLAMA_BASE_URL", "http://host.docker.internal:11434/v1"),
        )
