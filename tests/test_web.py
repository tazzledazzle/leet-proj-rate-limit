import pytest

from ratelimiter import RateLimiter, TokenBucketConfig
from ratelimiter.web import create_app


@pytest.fixture
def client(clock):
    limiter = RateLimiter({"chat": TokenBucketConfig(capacity=2, refill_rate=0.5)}, clock=clock)
    return create_app(limiter).test_client()


def send(client, client_id="alice", resource="chat", cost="1"):
    return client.post(
        "/request", data={"client_id": client_id, "resource": resource, "cost": cost}
    )


def test_empty_dashboard(client):
    response = client.get("/")
    assert response.status_code == 200
    assert "No requests yet." in response.text


def test_accepted_request(client):
    response = send(client)
    assert response.status_code == 200
    assert "Accepted" in response.text
    assert "alice" in response.text


def test_rejected_request_sets_retry_after(client):
    send(client, cost="2")
    response = send(client)
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "2"
    assert "Rejected" in response.text


def test_impossible_cost_has_no_retry_after(client):
    response = send(client, cost="3")
    assert response.status_code == 429
    assert "Retry-After" not in response.headers
    assert "can never be admitted" in response.text


@pytest.mark.parametrize(
    "overrides",
    [
        {"cost": "0"},
        {"cost": "abc"},
        {"resource": "nope"},
        {"client_id": " "},
        {"client_id": "x" * 65},
    ],
)
def test_bad_input(client, overrides):
    response = send(client, **overrides)
    assert response.status_code == 400
    assert 'role="alert"' in response.text


def test_client_id_is_escaped(client):
    response = send(client, client_id="<script>x</script>")
    assert "<script>x" not in response.text
    assert "&lt;script&gt;" in response.text


def test_default_app_uses_demo_resources():
    text = create_app().test_client().get("/").text
    assert "chat" in text and "embeddings" in text
