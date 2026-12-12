"""Minimal Flask web app for Azure App Service (Free F1) to trigger and view 4-service cycles."""

from __future__ import annotations

import os
from dataclasses import asdict
from pathlib import Path

from flask import Flask, jsonify, render_template_string

from config import StackSettings, load_dotenv, mask_url
from services import build_redis_client, run_cooperative_cycle

load_dotenv(Path(__file__).resolve().parent / ".env")

app = Flask(__name__)

_HTML_TEMPLATE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Cloud Stack Cooperative Monitor</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 780px; margin: 2rem auto; padding: 0 1rem; background: #0f172a; color: #e2e8f0; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 1.25rem; margin-bottom: 1rem; }
    h1 { font-size: 1.35rem; margin-top: 0; }
    code { background: #0f172a; padding: 0.15rem 0.4rem; border-radius: 4px; color: #38bdf8; }
    button { background: #2563eb; color: #fff; border: 0; padding: 0.65rem 1.1rem; border-radius: 8px; font-size: 0.95rem; cursor: pointer; }
    button:disabled { opacity: 0.6; cursor: wait; }
    pre { background: #0f172a; padding: 1rem; border-radius: 8px; overflow-x: auto; font-size: 0.85rem; }
    .ok { color: #4ade80; }
    .err { color: #f87171; }
  </style>
</head>
<body>
  <div class="card">
    <h1>Cloud Stack Cooperative Monitor (Azure F1)</h1>
    <p>Each click runs <strong>one</strong> lightweight cycle: <code>Redis -&gt; RabbitMQ -&gt; Neon -&gt; Aiven -&gt; Redis</code>.</p>
    <ul>
      {% for label, target in targets %}
      <li><strong>{{ label }}:</strong> <code>{{ target }}</code></li>
      {% endfor %}
    </ul>
    {% if config_error %}
      <p class="err">Configuration error: {{ config_error }}</p>
    {% else %}
      <button id="runBtn" onclick="runCycle()">Run 1 Lightweight Cycle</button>
    {% endif %}
  </div>
  <div class="card">
    <strong>Last Result</strong>
    <pre id="out">Click "Run 1 Lightweight Cycle" to test live cooperation across all 4 services.</pre>
  </div>
  <script>
    async function runCycle() {
      const btn = document.getElementById("runBtn");
      const out = document.getElementById("out");
      btn.disabled = true;
      out.textContent = "Running 1 cooperative cycle...";
      try {
        const res = await fetch("/api/run", { method: "POST" });
        const data = await res.json();
        out.textContent = JSON.stringify(data, null, 2);
      } catch (e) {
        out.textContent = "Request failed: " + e;
      } finally {
        btn.disabled = false;
      }
    }
  </script>
</body>
</html>
"""


def _load_settings_safe() -> tuple[StackSettings | None, str | None]:
    """Load StackSettings without crashing app startup if Azure env vars are not set yet."""
    try:
        return StackSettings.from_env(), None
    except ValueError as exc:
        return None, str(exc)


@app.get("/health")
def health() -> tuple[dict[str, str], int]:
    """Lightweight liveness endpoint that does not touch external cloud services."""
    return {"status": "ok"}, 200


@app.get("/")
def index() -> tuple[str, int]:
    """Render minimal status page with masked endpoints and a manual trigger button."""
    settings, config_error = _load_settings_safe()
    targets: list[tuple[str, str]] = []
    if settings is not None:
        targets = [
            ("Upstash Redis", mask_url(settings.redis_url)),
            ("CloudAMQP RabbitMQ", mask_url(settings.rabbitmq_url)),
            ("Neon Postgres", mask_url(settings.neon_url)),
            ("Aiven Postgres", mask_url(settings.aiven_url)),
        ]
    return render_template_string(_HTML_TEMPLATE, targets=targets, config_error=config_error), 200


@app.route("/api/run", methods=["GET", "POST"])
def api_run() -> tuple[object, int]:
    """Execute one cooperative 4-service cycle on demand and return JSON metrics."""
    settings, config_error = _load_settings_safe()
    if settings is None:
        return jsonify({"ok": False, "error": config_error}), 500

    redis_client = build_redis_client(settings.redis_url)
    try:
        result = run_cooperative_cycle(
            redis_client=redis_client,
            rabbitmq_url=settings.rabbitmq_url,
            neon_url=settings.neon_url,
            aiven_url=settings.aiven_url,
            prefix=settings.prefix,
            ttl_seconds=settings.ttl_seconds,
        )
        return jsonify({"ok": True, "cycle": asdict(result)}), 200
    except Exception as exc:  # noqa: BLE001 - surface clear error JSON for debugging
        return jsonify({"ok": False, "error": f"{type(exc).__name__}: {exc}"}), 502
    finally:
        redis_client.close()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, debug=False)
