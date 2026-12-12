"""Configuration loading and URL helpers for the Cloud Stack app and CLI."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse, urlunparse


def load_dotenv(env_path: Path) -> None:
    """Load KEY=VALUE pairs from a .env file without overriding existing environment variables."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def normalize_redis_url(raw_url: str, force_tls: bool | None) -> str:
    """Ensure Upstash or TLS-enabled Redis URLs use the rediss:// scheme."""
    parsed = urlparse(raw_url.strip())
    if parsed.scheme not in ("redis", "rediss"):
        raise ValueError(f"Unsupported Redis URL scheme: {parsed.scheme!r}")

    use_tls = force_tls if force_tls is not None else (
        parsed.scheme == "rediss" or (parsed.hostname or "").endswith(".upstash.io")
    )
    scheme = "rediss" if use_tls else "redis"
    return urlunparse(parsed._replace(scheme=scheme))


def mask_url(raw_url: str) -> str:
    """Return a credential-safe display string (scheme://host:port/path) for UI/terminal."""
    parsed = urlparse(raw_url.strip())
    host = parsed.hostname or "unknown"
    port = f":{parsed.port}" if parsed.port else ""
    path = parsed.path if parsed.path and parsed.path != "/" else ""
    return f"{parsed.scheme}://{host}{port}{path}"


@dataclass(frozen=True)
class StackSettings:
    """Runtime settings for the 4-service Cloud Stack."""

    redis_url: str
    rabbitmq_url: str
    neon_url: str
    aiven_url: str
    interval_seconds: int
    ttl_seconds: int
    prefix: str
    admin_email: str
    admin_password: str
    secret_key: str

    @classmethod
    def from_env(
        cls,
        interval_override: int | None = None,
        ttl_override: int | None = None,
        prefix_override: str | None = None,
        force_redis_tls: bool | None = None,
    ) -> StackSettings:
        """Build validated settings from environment variables and optional CLI overrides."""
        required = ("REDIS_URL", "RABBITMQ_URL", "NEON_DATABASE_URL", "AIVEN_DATABASE_URL")
        missing = [name for name in required if not os.environ.get(name, "").strip()]
        if missing:
            raise ValueError(f"Missing required environment variable(s): {', '.join(missing)}")

        if force_redis_tls is None and "REDIS_TLS" in os.environ:
            force_redis_tls = os.environ["REDIS_TLS"].strip().lower() in ("1", "true", "yes")

        interval = interval_override if interval_override is not None else int(
            os.environ.get("HEARTBEAT_INTERVAL", "60")
        )
        ttl = ttl_override if ttl_override is not None else 3600
        prefix = prefix_override or os.environ.get("KEY_PREFIX", "cloudstack")

        redis_url = normalize_redis_url(os.environ["REDIS_URL"], force_redis_tls)
        secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip() or hashlib.sha256(
            f"{redis_url}:cloudstack-session".encode("utf-8")
        ).hexdigest()

        return cls(
            redis_url=redis_url,
            rabbitmq_url=os.environ["RABBITMQ_URL"].strip(),
            neon_url=os.environ["NEON_DATABASE_URL"].strip(),
            aiven_url=os.environ["AIVEN_DATABASE_URL"].strip(),
            interval_seconds=max(5, interval),
            ttl_seconds=max(60, ttl),
            prefix=prefix,
            admin_email=os.environ.get("ADMIN_EMAIL", "admin@cloudstack.local").strip().lower(),
            admin_password=os.environ.get("ADMIN_PASSWORD", "Admin@123456"),
            secret_key=secret_key,
        )
