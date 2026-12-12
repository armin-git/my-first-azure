"""Lightweight service adapters for Redis, RabbitMQ, Neon Postgres, and Aiven Postgres."""

from __future__ import annotations

import json
import ssl
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pika
import psycopg
from psycopg import sql
import redis


@dataclass(frozen=True)
class StepMetric:
    """Timing and summary value for one pipeline stage."""

    latency_ms: float
    detail: str


@dataclass(frozen=True)
class CycleResult:
    """Aggregated outcome of one cooperative 4-service cycle."""

    seq: int
    timestamp: str
    redis_init: StepMetric
    rabbitmq: StepMetric
    neon: StepMetric
    aiven: StepMetric
    redis_sync: StepMetric


def build_redis_client(redis_url: str) -> redis.Redis:
    """Create a Redis client with short timeouts suitable for periodic checks."""
    return redis.Redis.from_url(
        redis_url,
        decode_responses=True,
        socket_connect_timeout=30,
        socket_timeout=30,
        health_check_interval=30,
    )


def redis_begin_event(
    client: redis.Redis, prefix: str, ttl_seconds: int
) -> tuple[int, str, StepMetric]:
    """Increment the shared sequence ID in Redis and mark the event as queued."""
    seq_key = f"{prefix}:event_seq"
    status_key = f"{prefix}:status"
    timestamp = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")

    start = time.perf_counter()
    pipe = client.pipeline(transaction=False)
    pipe.incr(seq_key)
    pipe.expire(seq_key, ttl_seconds)
    pipe.set(status_key, f"queued:{seq_key}", ex=ttl_seconds)
    results = pipe.execute()
    latency_ms = (time.perf_counter() - start) * 1000.0

    seq = int(results[0])
    return seq, timestamp, StepMetric(latency_ms=latency_ms, detail=f"seq={seq}")


def rabbitmq_relay_event(
    amqp_url: str, queue_name: str, payload: dict[str, Any]
) -> tuple[dict[str, Any], StepMetric]:
    """Publish one lightweight JSON event to CloudAMQP and immediately consume/ack it."""
    params = pika.URLParameters(amqp_url)
    params.socket_timeout = 30
    params.blocked_connection_timeout = 30
    if amqp_url.startswith("amqps://"):
        params.ssl_options = pika.SSLOptions(ssl.create_default_context())

    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    start = time.perf_counter()
    connection = pika.BlockingConnection(params)
    try:
        channel = connection.channel()
        channel.queue_declare(
            queue=queue_name,
            durable=False,
            auto_delete=False,
            arguments={"x-message-ttl": 300000, "x-max-length": 10},
        )
        channel.basic_publish(
            exchange="",
            routing_key=queue_name,
            body=body,
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=1),
        )

        # Drain at most one matching message so the queue stays near zero depth.
        received: dict[str, Any] | None = None
        for _ in range(3):
            method, _props, msg_body = channel.basic_get(queue=queue_name, auto_ack=False)
            if method is None:
                time.sleep(0.05)
                continue
            channel.basic_ack(delivery_tag=method.delivery_tag)
            decoded = json.loads(msg_body.decode("utf-8"))
            received = decoded
            if decoded.get("seq") == payload["seq"]:
                break

        if received is None:
            raise RuntimeError(f"Published seq={payload['seq']} to RabbitMQ, but queue returned empty.")
    finally:
        if connection.is_open:
            connection.close()

    latency_ms = (time.perf_counter() - start) * 1000.0
    return received, StepMetric(latency_ms=latency_ms, detail=f"pub/ack seq={received.get('seq')}")


def postgres_upsert_state(
    dsn: str, table_name: str, pipeline_name: str, payload: dict[str, Any], stage_label: str
) -> tuple[int, StepMetric]:
    """Upsert a single cooperative state row into Postgres and close the connection promptly."""
    table_ident = sql.Identifier(table_name)
    start = time.perf_counter()
    with psycopg.connect(dsn, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    """
                    CREATE TABLE IF NOT EXISTS {table} (
                        pipeline_name TEXT PRIMARY KEY,
                        last_seq BIGINT NOT NULL,
                        total_events BIGINT NOT NULL DEFAULT 0,
                        last_stage TEXT NOT NULL,
                        last_payload JSONB NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    """
                ).format(table=table_ident)
            )
            cur.execute(
                sql.SQL(
                    """
                    INSERT INTO {table} (
                        pipeline_name, last_seq, total_events, last_stage, last_payload, updated_at
                    )
                    VALUES (%s, %s, 1, %s, %s::jsonb, NOW())
                    ON CONFLICT (pipeline_name) DO UPDATE SET
                        last_seq = EXCLUDED.last_seq,
                        total_events = {table}.total_events + 1,
                        last_stage = EXCLUDED.last_stage,
                        last_payload = EXCLUDED.last_payload,
                        updated_at = NOW()
                    RETURNING total_events;
                    """
                ).format(table=table_ident),
                (pipeline_name, int(payload["seq"]), stage_label, json.dumps(payload)),
            )
            row = cur.fetchone()
        conn.commit()

    latency_ms = (time.perf_counter() - start) * 1000.0
    total_events = int(row[0]) if row else 0
    return total_events, StepMetric(latency_ms=latency_ms, detail=f"total={total_events}")


def redis_commit_sync(
    client: redis.Redis,
    prefix: str,
    seq: int,
    timestamp: str,
    neon_total: int,
    aiven_total: int,
    ttl_seconds: int,
) -> StepMetric:
    """Store the verified cross-service state back into Redis with TTL."""
    status_key = f"{prefix}:status"
    summary_key = f"{prefix}:summary"

    start = time.perf_counter()
    pipe = client.pipeline(transaction=False)
    pipe.set(status_key, f"synced:seq={seq}", ex=ttl_seconds)
    pipe.hset(
        summary_key,
        mapping={
            "seq": str(seq),
            "neon_total": str(neon_total),
            "aiven_total": str(aiven_total),
            "status": "synced",
            "updated_at": timestamp,
        },
    )
    pipe.expire(summary_key, ttl_seconds)
    pipe.execute()
    latency_ms = (time.perf_counter() - start) * 1000.0

    return StepMetric(latency_ms=latency_ms, detail="status=synced")


def run_cooperative_cycle(
    redis_client: redis.Redis,
    rabbitmq_url: str,
    neon_url: str,
    aiven_url: str,
    prefix: str,
    ttl_seconds: int,
) -> CycleResult:
    """Execute one full 4-service cooperative cycle: Redis -> RabbitMQ -> Neon -> Aiven -> Redis."""
    seq, timestamp, redis_init = redis_begin_event(redis_client, prefix, ttl_seconds)

    event_payload: dict[str, Any] = {
        "seq": seq,
        "ts": timestamp,
        "pipeline": prefix,
        "origin": "upstash-redis",
    }
    consumed_payload, rabbitmq_metric = rabbitmq_relay_event(
        rabbitmq_url, f"{prefix}.events", event_payload
    )

    neon_payload = {**consumed_payload, "broker": "cloudamqp-rabbitmq"}
    neon_total, neon_metric = postgres_upsert_state(
        neon_url,
        table_name="cloudstack_pipeline_state",
        pipeline_name=prefix,
        payload=neon_payload,
        stage_label="neon-primary",
    )

    aiven_payload = {**neon_payload, "neon_total": neon_total}
    aiven_total, aiven_metric = postgres_upsert_state(
        aiven_url,
        table_name="cloudstack_audit_state",
        pipeline_name=prefix,
        payload=aiven_payload,
        stage_label="aiven-mirror",
    )

    redis_sync = redis_commit_sync(
        redis_client,
        prefix=prefix,
        seq=seq,
        timestamp=timestamp,
        neon_total=neon_total,
        aiven_total=aiven_total,
        ttl_seconds=ttl_seconds,
    )

    return CycleResult(
        seq=seq,
        timestamp=timestamp,
        redis_init=redis_init,
        rabbitmq=rabbitmq_metric,
        neon=neon_metric,
        aiven=aiven_metric,
        redis_sync=redis_sync,
    )
