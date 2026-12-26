# LLM Rate Limiter

A thread-safe, in-memory rate limiter for an LLM API gateway where multiple clients share API
resources. It offers Sliding Window and Token Bucket strategies, keeps independent state per client
and resource, and ships with a small Jinja2 dashboard for trying it out.

See the [problem statement](docs/problem-statement.md) for the criteria this project addresses.

## Contents

- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Configuration](#configuration)
- [Design](#design)
- [Limitations](#limitations)
- [Development](#development)
- [Project Structure](#project-structure)
- [Contributing](#contributing)
- [License](#license)

## Features

- Sliding Window and Token Bucket strategies, configurable per resource
- Isolated limits for every `(client, resource)` pair
- Weighted requests (for example, one unit per LLM token)
- Each decision reports acceptance, remaining capacity and recovery time
- Request and unit statistics, filterable by client and resource
- Safe under concurrent access from multiple threads

## Requirements

- Python 3.11+
- [uv](https://docs.astral.sh/uv/)

## Installation

```bash
git clone https://github.com/tazzledazzle/leet-proj-rate-limit.git
cd leet-proj-rate-limit
uv sync
```

## Usage

### Library

```python
from ratelimiter import RateLimiter, SlidingWindowConfig, TokenBucketConfig

limiter = RateLimiter(
    {
        "chat": TokenBucketConfig(capacity=10, refill_rate=0.5),
        "embeddings": SlidingWindowConfig(limit=20, window_seconds=60),
    }
)

decision = limiter.acquire("client-a", "chat", cost=3)
if not decision.allowed:
    print(f"Retry in {decision.retry_after} seconds")

print(limiter.stats(client_id="client-a"))
```

### Dashboard

```bash
uv run ratelimiter-ui
```

Open <http://127.0.0.1:8000>. Rejected requests return HTTP 429, with a `Retry-After` header when
waiting would help.

The dashboard is a local demo. It has no authentication or CSRF protection, and anyone who can reach
it can spend any client's capacity, so do not expose it to a network.

## Configuration

| Strategy | Parameters | Behaviour |
| --- | --- | --- |
| `SlidingWindowConfig` | `limit`, `window_seconds` | At most `limit` units in any window |
| `TokenBucketConfig` | `capacity`, `refill_rate` (units/second) | Bursts up to `capacity`, then a steady rate |

Pass `default=<config>` to `RateLimiter` to cover resources that are not listed. Without a default,
an unlisted resource raises `UnknownResourceError`.

### Idle-state eviction

| Setting | Default | Meaning |
| --- | --- | --- |
| `idle_ttl` | 600 | Seconds a key must be unused, and at full capacity, before it is dropped |
| `sweep_interval` | 60 | Minimum seconds between sweeps, which run during `acquire` |

Eviction never grants a client extra capacity. `evict_idle()` runs a sweep on demand.

### Decision fields

| Field | Meaning |
| --- | --- |
| `allowed` | Whether the request was accepted |
| `remaining` | Whole units that could be admitted right now |
| `retry_after` | Seconds until this cost would fit; `0` if accepted; `None` if it exceeds capacity |
| `reset_after` | Seconds until full capacity returns |

## Design

- **Sliding window log.** Each accepted request is stored until it expires. This is exact, and uses
  at most `limit` entries per key.
- **Lazy token refill.** Tokens are computed from elapsed time when a key is read, so no background
  thread is needed.
- **A single lock.** It makes each decision and its statistics one atomic step and gives consistent
  aggregate reads. The trade-off is that all keys contend for it.
- **Monotonic clock.** Wall-clock adjustments cannot grant or remove capacity. The clock is
  injectable for tests.
- **Rejections are free.** A rejected request consumes no capacity, but is counted in statistics.

## Limitations

- State lives in one process. Multiple gateway instances each enforce their own limits.
- State is lost on restart.
- Limits apply per client. There is no combined cap on a resource across all clients.
- Statistics are kept for every `(client, resource)` pair ever seen, so memory still grows slowly
  with the number of distinct pairs. No idle state is freed while there is no traffic.
- Client IDs are trusted as given. A real gateway should derive them from authentication.

## Development

```bash
uv run pytest          # tests with coverage (fails below 85%)
uv run ruff check .    # lint
uv run ruff format .   # format
uv run flake8          # lint (configured in pyproject.toml via flake8-pyproject)
```

Work items are tracked with [beads](https://github.com/steveyegge/beads): run `bd ready` to list
open work.

## Project Structure

```text
src/ratelimiter/
  strategies.py   # Sliding Window and Token Bucket
  limiter.py      # thread-safe, per-key orchestration and statistics
  models.py       # Decision, Stats, KeyStatus
  web.py          # Flask app
  templates/      # Jinja2 page and UI component macros
tests/
docs/             # problem statement
```

## Contributing

1. Create a branch from `main`.
2. Add tests for your change.
3. Make sure the commands under [Development](#development) pass.
4. Open a pull request.

## License

No license has been chosen yet, so default copyright applies.
