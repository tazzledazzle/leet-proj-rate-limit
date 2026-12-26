"""Local demo dashboard for the limiter, rendered with Jinja2 templates."""

import math

from flask import Flask, render_template, request

from ratelimiter.limiter import RateLimiter, UnknownResourceError
from ratelimiter.strategies import SlidingWindowConfig, TokenBucketConfig

MAX_CLIENT_ID_LENGTH = 64


def demo_limiter() -> RateLimiter:
    return RateLimiter(
        {
            "chat": TokenBucketConfig(capacity=10, refill_rate=0.5),
            "embeddings": SlidingWindowConfig(limit=20, window_seconds=60),
        }
    )


def create_app(limiter: RateLimiter | None = None) -> Flask:
    app = Flask(__name__)
    limiter = limiter or demo_limiter()

    def page(status: int = 200, headers: dict | None = None, **context):
        body = render_template(
            "dashboard.html",
            resources=limiter.resources,
            rows=limiter.snapshot(),
            totals=limiter.stats(),
            **context,
        )
        return body, status, headers or {}

    @app.get("/")
    def dashboard():
        return page()

    @app.post("/request")
    def submit():
        client_id = request.form.get("client_id", "").strip()
        resource = request.form.get("resource", "")
        if not client_id or len(client_id) > MAX_CLIENT_ID_LENGTH:
            return page(400, error=f"Client ID must be 1-{MAX_CLIENT_ID_LENGTH} characters.")
        try:
            decision = limiter.acquire(client_id, resource, int(request.form.get("cost", "")))
        except ValueError:
            return page(400, error="Cost must be a positive whole number.")
        except UnknownResourceError:
            return page(400, error="Unknown resource.")
        if decision.allowed:
            return page(decision=decision)
        headers = {}
        if decision.retry_after is not None:
            headers["Retry-After"] = str(math.ceil(decision.retry_after))
        return page(429, headers, decision=decision)

    return app


def main() -> None:  # pragma: no cover - starts a blocking server
    create_app().run(host="127.0.0.1", port=8000)
