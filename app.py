"""Flask web application for the 4-service cooperative chat room on Azure App Service."""

from __future__ import annotations

import os
from functools import wraps
from pathlib import Path
from typing import Any, Callable

from flask import Flask, jsonify, render_template, request, session

from chat_store import (
    authenticate_user,
    get_audit_logs,
    get_chat_snapshot,
    list_users,
    register_user,
    send_chat_message,
    set_user_status,
)
from config import StackSettings, load_dotenv, mask_url

load_dotenv(Path(__file__).resolve().parent / ".env")

app = Flask(__name__)


def _load_settings_safe() -> tuple[StackSettings | None, str | None]:
    """Load StackSettings and configure Flask session secret without crashing startup."""
    try:
        settings = StackSettings.from_env()
        if not app.secret_key:
            app.secret_key = settings.secret_key
        return settings, None
    except ValueError as exc:
        return None, str(exc)


_initial_settings, _ = _load_settings_safe()
if _initial_settings is not None:
    app.secret_key = _initial_settings.secret_key


def _require_auth(admin_only: bool = False) -> Callable[..., Any]:
    """Protect API endpoints with session authentication and optional admin role check."""
    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            user = session.get("user")
            if not user:
                return jsonify({"ok": False, "error": "ابتدا وارد حساب کاربری شوید."}), 401
            if admin_only and user.get("role") != "admin":
                return jsonify({"ok": False, "error": "دسترسی فقط برای ادمین مجاز است."}), 403
            return fn(*args, **kwargs)
        return wrapper
    return decorator


@app.errorhandler(Exception)
def handle_api_exception(exc: Exception) -> Any:
    """Return consistent JSON error payloads for /api/* routes."""
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": f"{type(exc).__name__}: {exc}"}), 502
    raise exc


@app.get("/health")
def health() -> tuple[dict[str, str], int]:
    """Lightweight liveness endpoint that does not touch external cloud services."""
    return {"status": "ok"}, 200


@app.get("/")
def index() -> tuple[str, int]:
    """Render the chat room, live pipeline inspector, and admin panel."""
    settings, config_error = _load_settings_safe()
    targets: list[tuple[str, str]] = []
    if settings is not None:
        targets = [
            ("Upstash Redis", mask_url(settings.redis_url)),
            ("CloudAMQP RabbitMQ", mask_url(settings.rabbitmq_url)),
            ("Neon Postgres", mask_url(settings.neon_url)),
            ("Aiven Postgres", mask_url(settings.aiven_url)),
        ]
    return render_template("index.html", targets=targets, config_error=config_error), 200


@app.get("/api/me")
def api_me() -> tuple[object, int]:
    """Return the current authenticated user from the session cookie."""
    user = session.get("user")
    return jsonify({"authenticated": bool(user), "user": user}), 200


@app.post("/api/register")
def api_register() -> tuple[object, int]:
    """Register a pending user with email, password, and confirm_password."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500

    data = request.get_json(silent=True) or {}
    ok, message, trace = register_user(
        settings,
        email=str(data.get("email", "")),
        password=str(data.get("password", "")),
        confirm_password=str(data.get("confirm_password", "")),
    )
    status_code = 201 if ok else 400
    return jsonify({"ok": ok, "message": message, "error": None if ok else message, "trace": trace}), status_code


@app.post("/api/login")
def api_login() -> tuple[object, int]:
    """Authenticate an approved user or admin and establish a session."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500

    data = request.get_json(silent=True) or {}
    ok, message, user = authenticate_user(
        settings,
        email=str(data.get("email", "")),
        password=str(data.get("password", "")),
    )
    if not ok or user is None:
        return jsonify({"ok": False, "error": message}), 401

    session["user"] = user
    return jsonify({"ok": True, "message": message, "user": user}), 200


@app.post("/api/logout")
def api_logout() -> tuple[object, int]:
    """Clear the current user session."""
    session.pop("user", None)
    return jsonify({"ok": True}), 200


@app.get("/api/messages")
@_require_auth()
def api_get_messages() -> tuple[object, int]:
    """Fetch recent chat messages and live traces (Redis-cached for zero DB load)."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500

    client_version = request.args.get("version")
    try:
        snapshot = get_chat_snapshot(settings, client_version=client_version)
        return jsonify({"ok": True, **snapshot}), 200
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": f"{type(exc).__name__}: {exc}"}), 502


@app.post("/api/messages")
@_require_auth()
def api_send_message() -> tuple[object, int]:
    """Send a message through Redis -> RabbitMQ -> Neon -> Aiven -> Redis and return live trace."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500

    user = session["user"]
    data = request.get_json(silent=True) or {}
    try:
        ok, message, payload = send_chat_message(
            settings,
            sender_email=user["email"],
            body=str(data.get("body", "")),
        )
        if not ok or payload is None:
            return jsonify({"ok": False, "error": message}), 400
        return jsonify({"ok": True, "message": message, **payload}), 201
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": f"{type(exc).__name__}: {exc}"}), 502


@app.get("/api/admin/users")
@_require_auth(admin_only=True)
def api_admin_users() -> tuple[object, int]:
    """List all registered users so the admin can approve or reject pending accounts."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500
    return jsonify({"ok": True, "users": list_users(settings)}), 200


@app.post("/api/admin/users/<int:user_id>/status")
@_require_auth(admin_only=True)
def api_admin_user_status(user_id: int) -> tuple[object, int]:
    """Approve or reject a pending user account."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500

    user = session["user"]
    data = request.get_json(silent=True) or {}
    ok, message, trace = set_user_status(
        settings,
        admin_email=user["email"],
        user_id=user_id,
        new_status=str(data.get("status", "")),
    )
    return jsonify({"ok": ok, "message": message, "error": None if ok else message, "trace": trace}), (
        200 if ok else 400
    )


@app.get("/api/admin/audit")
@_require_auth(admin_only=True)
def api_admin_audit() -> tuple[object, int]:
    """Return latest audit log entries from Aiven Postgres."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500
    return jsonify({"ok": True, "logs": get_audit_logs(settings)}), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, debug=False)
