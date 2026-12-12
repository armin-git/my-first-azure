"""CLI runner for the lightweight cooperative 4-service Cloud Stack."""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from config import StackSettings, load_dotenv, mask_url
from services import CycleResult, StepMetric, build_redis_client, run_cooperative_cycle


def parse_args() -> argparse.Namespace:
    """Parse CLI flags for interval, TTL, run limits, and TLS options."""
    parser = argparse.ArgumentParser(
        description="Lightweight cooperative Cloud Stack (Redis -> RabbitMQ -> Neon -> Aiven -> Redis)."
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Seconds between cycles (default: 60, minimum: 5).",
    )
    parser.add_argument(
        "--ttl",
        type=int,
        default=None,
        help="Redis key TTL in seconds (default: 3600).",
    )
    parser.add_argument(
        "--prefix",
        default=None,
        help="Key/queue/pipeline prefix (default: cloudstack).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single cycle and exit.",
    )
    parser.add_argument(
        "--ticks",
        type=int,
        default=0,
        help="Stop after N cycle attempts (0 = run until Ctrl+C).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simulate all 4 services locally without network calls (for CLI verification).",
    )
    tls_group = parser.add_mutually_exclusive_group()
    tls_group.add_argument("--tls", dest="force_tls", action="store_true", default=None)
    tls_group.add_argument("--no-tls", dest="force_tls", action="store_false")
    return parser.parse_args()


def simulate_cycle(seq: int) -> CycleResult:
    """Produce a local dry-run cycle result to verify CLI formatting offline."""
    timestamp = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
    return CycleResult(
        seq=seq,
        timestamp=timestamp,
        redis_init=StepMetric(latency_ms=12.0, detail=f"seq={seq}"),
        rabbitmq=StepMetric(latency_ms=25.0, detail=f"pub/ack seq={seq}"),
        neon=StepMetric(latency_ms=40.0, detail=f"total={seq}"),
        aiven=StepMetric(latency_ms=45.0, detail=f"total={seq}"),
        redis_sync=StepMetric(latency_ms=11.0, detail="status=synced"),
    )


def print_banner(settings: StackSettings, dry_run: bool) -> None:
    """Display masked endpoints and helpful redis-cli inspection commands."""
    mode = "DRY-RUN (local simulation)" if dry_run else "LIVE"
    print("=" * 78)
    print(f"Cloud Stack Cooperative CLI Monitor [{mode}]")
    print(f"1. Upstash Redis  : {mask_url(settings.redis_url)}")
    print(f"2. CloudAMQP RMQ  : {mask_url(settings.rabbitmq_url)}")
    print(f"3. Neon Postgres  : {mask_url(settings.neon_url)}")
    print(f"4. Aiven Postgres : {mask_url(settings.aiven_url)}")
    print(
        f"Config: interval={settings.interval_seconds}s | ttl={settings.ttl_seconds}s | "
        f"prefix={settings.prefix}"
    )
    print("-" * 78)
    print(
        f"Inspect in redis-cli: GET {settings.prefix}:event_seq  |  "
        f"GET {settings.prefix}:status  |  HGETALL {settings.prefix}:summary"
    )
    print("=" * 78)


def print_cycle(result: CycleResult) -> None:
    """Print one concise, live-updating line showing all 4 services cooperating."""
    total_ms = (
        result.redis_init.latency_ms
        + result.rabbitmq.latency_ms
        + result.neon.latency_ms
        + result.aiven.latency_ms
        + result.redis_sync.latency_ms
    )
    print(
        f"[{result.timestamp}] OK ({total_ms:5.0f}ms) | "
        f"Redis({result.redis_init.detail}, {result.redis_init.latency_ms:.0f}ms) -> "
        f"RMQ({result.rabbitmq.detail}, {result.rabbitmq.latency_ms:.0f}ms) -> "
        f"Neon({result.neon.detail}, {result.neon.latency_ms:.0f}ms) -> "
        f"Aiven({result.aiven.detail}, {result.aiven.latency_ms:.0f}ms) -> "
        f"Redis({result.redis_sync.detail}, {result.redis_sync.latency_ms:.0f}ms)"
    )


def sleep_with_countdown(seconds: int, is_tty: bool) -> None:
    """Wait between cycles while showing a single-line countdown in interactive terminals."""
    for remaining in range(seconds, 0, -1):
        if is_tty:
            sys.stdout.write(f"\rNext lightweight cycle in {remaining:3d}s (Ctrl+C to stop)... ")
            sys.stdout.flush()
        time.sleep(1)
    if is_tty:
        sys.stdout.write("\r" + " " * 64 + "\r")
        sys.stdout.flush()


def main() -> int:
    load_dotenv(Path(__file__).resolve().parent / ".env")
    args = parse_args()

    try:
        settings = StackSettings.from_env(
            interval_override=args.interval,
            ttl_override=args.ttl,
            prefix_override=args.prefix,
            force_redis_tls=args.force_tls,
        )
    except ValueError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 1

    is_tty = sys.stdout.isatty()
    print_banner(settings, args.dry_run)
    sys.stdout.flush()

    redis_client = None if args.dry_run else build_redis_client(settings.redis_url)
    attempts = 0
    successes = 0

    try:
        while True:
            attempts += 1
            try:
                if args.dry_run:
                    result = simulate_cycle(attempts)
                else:
                    assert redis_client is not None
                    result = run_cooperative_cycle(
                        redis_client=redis_client,
                        rabbitmq_url=settings.rabbitmq_url,
                        neon_url=settings.neon_url,
                        aiven_url=settings.aiven_url,
                        prefix=settings.prefix,
                        ttl_seconds=settings.ttl_seconds,
                    )
                successes += 1
                print_cycle(result)
            except Exception as exc:  # noqa: BLE001 - keep monitor alive across transient network errors
                now_str = datetime.now().astimezone().isoformat(timespec="seconds")
                print(f"[{now_str}] WARN | Cycle #{attempts} failed: {exc}", file=sys.stderr)

            if args.once or (args.ticks > 0 and attempts >= args.ticks):
                break

            sleep_with_countdown(settings.interval_seconds, is_tty)
    except KeyboardInterrupt:
        if is_tty:
            sys.stdout.write("\r" + " " * 64 + "\r")
        print(f"\nStopped cleanly. Completed {successes}/{attempts} cycle(s).")
    finally:
        if redis_client is not None:
            redis_client.close()

    return 0 if successes > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
