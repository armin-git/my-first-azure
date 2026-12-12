"""4-service chat store: Upstash Redis, CloudAMQP RabbitMQ, Neon Postgres, and Aiven Postgres."""

from __future__ import annotations

import json
import re
import time
from datetime import datetime, timezone
from typing import Any

import psycopg
from werkzeug.security import check_password_hash, generate_password_hash

from config import StackSettings
from services import build_redis_client, rabbitmq_relay_event

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_schema_initialized = False


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ensure_chat_schema(settings: StackSettings) -> None:
    """Create chat tables in Neon and audit table in Aiven once per worker process."""
    global _schema_initialized
    if _schema_initialized:
        return

    with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS chat_users (
                    id BIGSERIAL PRIMARY KEY,
                    email TEXT UNIQUE NOT NULL,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'user',
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS chat_messages (
                    id BIGSERIAL PRIMARY KEY,
                    seq BIGINT NOT NULL DEFAULT 0,
                    sender_email TEXT NOT NULL,
                    body TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                INSERT INTO chat_users (email, password_hash, role, status)
                VALUES (%s, %s, 'admin', 'approved')
                ON CONFLICT (email) DO NOTHING;
                """,
                (settings.admin_email, generate_password_hash(settings.admin_password)),
            )
        conn.commit()

    with psycopg.connect(settings.aiven_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS chat_audit_log (
                    id BIGSERIAL PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    actor_email TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    payload_seq BIGINT NOT NULL DEFAULT 0,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
        conn.commit()

    _schema_initialized = True


def _record_aiven_audit(
    aiven_url: str, event_type: str, actor_email: str, summary: str, payload_seq: int = 0
) -> float:
    """Write one audit row to Aiven Postgres and return latency in ms."""
    start = time.perf_counter()
    with psycopg.connect(aiven_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO chat_audit_log (event_type, actor_email, summary, payload_seq)
                VALUES (%s, %s, %s, %s);
                """,
                (event_type, actor_email, summary, payload_seq),
            )
        conn.commit()
    return round((time.perf_counter() - start) * 1000.0, 1)


def _push_trace_to_redis(settings: StackSettings, trace_entry: dict[str, Any]) -> float:
    """Append a pipeline trace to Upstash Redis (capped at 10 entries) and return latency ms."""
    client = build_redis_client(settings.redis_url)
    trace_key = f"{settings.prefix}:chat:traces"
    start = time.perf_counter()
    try:
        pipe = client.pipeline(transaction=False)
        pipe.lpush(trace_key, json.dumps(trace_entry, separators=(",", ":")))
        pipe.ltrim(trace_key, 0, 9)
        pipe.expire(trace_key, settings.ttl_seconds)
        pipe.execute()
    finally:
        client.close()
    return round((time.perf_counter() - start) * 1000.0, 1)


def register_user(
    settings: StackSettings, email: str, password: str, confirm_password: str
) -> tuple[bool, str, dict[str, Any] | None]:
    """Register a new user in Neon (status=pending) and log to Aiven + Redis trace."""
    clean_email = email.strip().lower()
    if not _EMAIL_RE.match(clean_email):
        return False, "Invalid email format.", None
    if len(password) < 6:
        return False, "Password must be at least 6 characters.", None
    if password != confirm_password:
        return False, "Password and confirmation do not match.", None

    ensure_chat_schema(settings)

    t0 = time.perf_counter()
    with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM chat_users WHERE email = %s;", (clean_email,))
            if cur.fetchone() is not None:
                return False, "This email is already registered.", None
            cur.execute(
                """
                INSERT INTO chat_users (email, password_hash, role, status)
                VALUES (%s, %s, 'user', 'pending');
                """,
                (clean_email, generate_password_hash(password)),
            )
        conn.commit()
    neon_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    aiven_ms = _record_aiven_audit(
        settings.aiven_url, "user_registered", clean_email, "status=pending"
    )
    trace_entry = {
        "action": "register",
        "actor": clean_email,
        "ts": _now_iso(),
        "steps": [
            {"step": 1, "service": "Neon Postgres", "detail": "INSERT user (pending)", "ms": neon_ms},
            {"step": 2, "service": "Aiven Postgres", "detail": "Audit user_registered", "ms": aiven_ms},
        ],
    }
    _push_trace_to_redis(settings, trace_entry)
    return True, "Registration complete! Waiting for admin approval.", trace_entry


def authenticate_user(
    settings: StackSettings, email: str, password: str
) -> tuple[bool, str, dict[str, str] | None]:
    """Authenticate email/password against Neon Postgres and enforce approved status."""
    ensure_chat_schema(settings)
    clean_email = email.strip().lower()

    with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT email, password_hash, role, status FROM chat_users WHERE email = %s;",
                (clean_email,),
            )
            row = cur.fetchone()

    if row is None or not check_password_hash(row[1], password):
        return False, "Invalid email or password.", None

    user_email, _pw_hash, role, status = row
    if status == "pending":
        return False, "Your account is still pending admin approval.", None
    if status == "rejected":
        return False, "Your registration request was rejected by the admin.", None

    return True, "Login successful.", {"email": user_email, "role": role}


def list_users(settings: StackSettings) -> list[dict[str, Any]]:
    """Return all users from Neon Postgres ordered with pending requests first."""
    ensure_chat_schema(settings)
    with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, email, role, status, created_at
                FROM chat_users
                ORDER BY (status = 'pending') DESC, created_at DESC;
                """
            )
            rows = cur.fetchall()
    return [
        {
            "id": r[0],
            "email": r[1],
            "role": r[2],
            "status": r[3],
            "created_at": r[4].isoformat(timespec="seconds"),
        }
        for r in rows
    ]


def set_user_status(
    settings: StackSettings, admin_email: str, user_id: int, new_status: str
) -> tuple[bool, str, dict[str, Any] | None]:
    """Approve or reject a user in Neon Postgres and log the decision to Aiven + Redis."""
    if new_status not in ("approved", "rejected"):
        return False, "Invalid status.", None
    ensure_chat_schema(settings)

    t0 = time.perf_counter()
    with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE chat_users
                SET status = %s
                WHERE id = %s AND role <> 'admin'
                RETURNING email;
                """,
                (new_status, user_id),
            )
            row = cur.fetchone()
        conn.commit()
    neon_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    if row is None:
        return False, "User not found or cannot be modified.", None

    target_email = row[0]
    aiven_ms = _record_aiven_audit(
        settings.aiven_url, f"user_{new_status}", admin_email, f"target={target_email}"
    )
    trace_entry = {
        "action": f"admin_{new_status}",
        "actor": admin_email,
        "ts": _now_iso(),
        "steps": [
            {"step": 1, "service": "Neon Postgres", "detail": f"{target_email} -> {new_status}", "ms": neon_ms},
            {"step": 2, "service": "Aiven Postgres", "detail": f"Audit user_{new_status}", "ms": aiven_ms},
        ],
    }
    _push_trace_to_redis(settings, trace_entry)
    return True, f"User {target_email} updated to {new_status}.", trace_entry


def send_chat_message(
    settings: StackSettings, sender_email: str, body: str
) -> tuple[bool, str, dict[str, Any] | None]:
    """Send a chat message through all 4 services and return the live step-by-step trace."""
    clean_body = body.strip()
    if not clean_body:
        return False, "Message cannot be empty.", None
    if len(clean_body) > 1000:
        return False, "Message cannot exceed 1000 characters.", None

    ensure_chat_schema(settings)
    ts = _now_iso()
    seq_key = f"{settings.prefix}:chat:seq"
    msg_key = f"{settings.prefix}:chat:messages"
    trace_key = f"{settings.prefix}:chat:traces"
    ver_key = f"{settings.prefix}:chat:version"

    # 1. Upstash Redis: generate sequence number
    redis_client = build_redis_client(settings.redis_url)
    try:
        t1 = time.perf_counter()
        seq = int(redis_client.incr(seq_key))
        redis_client.expire(seq_key, settings.ttl_seconds)
        step1_ms = round((time.perf_counter() - t1) * 1000.0, 1)

        # 2. CloudAMQP RabbitMQ: publish & ack message
        payload = {"seq": seq, "sender": sender_email, "body": clean_body, "ts": ts}
        consumed, rmq_metric = rabbitmq_relay_event(
            settings.rabbitmq_url, f"{settings.prefix}.chat", payload
        )
        step2_ms = round(rmq_metric.latency_ms, 1)

        # 3. Neon Postgres: persist primary chat message
        t3 = time.perf_counter()
        with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO chat_messages (seq, sender_email, body)
                    VALUES (%s, %s, %s)
                    RETURNING id, created_at;
                    """,
                    (seq, consumed["sender"], consumed["body"]),
                )
                row = cur.fetchone()
            conn.commit()
        step3_ms = round((time.perf_counter() - t3) * 1000.0, 1)
        msg_id = int(row[0]) if row else seq
        created_at = row[1].isoformat(timespec="seconds") if row else ts

        # 4. Aiven Postgres: write audit trail
        step4_ms = _record_aiven_audit(
            settings.aiven_url,
            "message_sent",
            sender_email,
            f"len={len(clean_body)}",
            payload_seq=seq,
        )

        # 5. Upstash Redis: cache message, live trace, and bump version
        message_obj = {
            "id": msg_id,
            "seq": seq,
            "sender": sender_email,
            "body": clean_body,
            "ts": created_at,
        }
        trace_entry = {
            "action": "send_message",
            "actor": sender_email,
            "seq": seq,
            "ts": created_at,
            "steps": [
                {"step": 1, "service": "Upstash Redis", "detail": f"INCR seq={seq}", "ms": step1_ms},
                {"step": 2, "service": "CloudAMQP RabbitMQ", "detail": f"Publish & Ack seq={seq}", "ms": step2_ms},
                {"step": 3, "service": "Neon Postgres", "detail": f"INSERT message id={msg_id}", "ms": step3_ms},
                {"step": 4, "service": "Aiven Postgres", "detail": f"Audit message_sent seq={seq}", "ms": step4_ms},
                {"step": 5, "service": "Upstash Redis", "detail": f"Cache msg & version={seq}", "ms": 0.0},
            ],
        }
        t5 = time.perf_counter()
        pipe = redis_client.pipeline(transaction=False)
        pipe.lpush(msg_key, json.dumps(message_obj, separators=(",", ":")))
        pipe.ltrim(msg_key, 0, 29)
        pipe.expire(msg_key, settings.ttl_seconds)
        pipe.lpush(trace_key, json.dumps(trace_entry, separators=(",", ":")))
        pipe.ltrim(trace_key, 0, 9)
        pipe.expire(trace_key, settings.ttl_seconds)
        pipe.set(ver_key, str(seq), ex=settings.ttl_seconds)
        pipe.execute()
        step5_ms = round((time.perf_counter() - t5) * 1000.0, 1)
        trace_entry["steps"][4]["ms"] = step5_ms

        return True, "Message sent.", {"message": message_obj, "trace": trace_entry}
    finally:
        redis_client.close()


def get_chat_snapshot(settings: StackSettings, client_version: str | None = None) -> dict[str, Any]:
    """Read chat messages and traces from Redis first (zero DB load when unchanged)."""
    ver_key = f"{settings.prefix}:chat:version"
    msg_key = f"{settings.prefix}:chat:messages"
    trace_key = f"{settings.prefix}:chat:traces"

    redis_client = build_redis_client(settings.redis_url)
    try:
        current_version = redis_client.get(ver_key)
        if client_version and current_version and client_version == current_version:
            return {"changed": False, "version": current_version}

        raw_messages = redis_client.lrange(msg_key, 0, 29)
        raw_traces = redis_client.lrange(trace_key, 0, 9)

        messages = [json.loads(item) for item in reversed(raw_messages)]
        traces = [json.loads(item) for item in raw_traces]

        if not messages:
            ensure_chat_schema(settings)
            with psycopg.connect(settings.neon_url, connect_timeout=30) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT id, seq, sender_email, body, created_at
                        FROM chat_messages
                        ORDER BY id DESC
                        LIMIT 30;
                        """
                    )
                    rows = cur.fetchall()
            messages = [
                {
                    "id": int(r[0]),
                    "seq": int(r[1]),
                    "sender": r[2],
                    "body": r[3],
                    "ts": r[4].isoformat(timespec="seconds"),
                }
                for r in reversed(rows)
            ]
            if messages:
                pipe = redis_client.pipeline(transaction=False)
                for msg in messages:
                    pipe.lpush(msg_key, json.dumps(msg, separators=(",", ":")))
                pipe.ltrim(msg_key, 0, 29)
                pipe.expire(msg_key, settings.ttl_seconds)
                latest_ver = str(messages[-1]["seq"] or messages[-1]["id"])
                pipe.set(ver_key, latest_ver, ex=settings.ttl_seconds)
                pipe.execute()
                current_version = latest_ver

        return {
            "changed": True,
            "version": current_version or "0",
            "messages": messages,
            "traces": traces,
        }
    finally:
        redis_client.close()


def get_audit_logs(settings: StackSettings, limit: int = 15) -> list[dict[str, Any]]:
    """Read latest audit entries from Aiven Postgres for the Admin panel."""
    ensure_chat_schema(settings)
    with psycopg.connect(settings.aiven_url, connect_timeout=30) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, event_type, actor_email, summary, payload_seq, created_at
                FROM chat_audit_log
                ORDER BY id DESC
                LIMIT %s;
                """,
                (limit,),
            )
            rows = cur.fetchall()
    return [
        {
            "id": int(r[0]),
            "event_type": r[1],
            "actor_email": r[2],
            "summary": r[3],
            "payload_seq": int(r[4]),
            "created_at": r[5].isoformat(timespec="seconds"),
        }
        for r in rows
    ]
