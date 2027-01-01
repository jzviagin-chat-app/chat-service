# chat-service

The real-time messaging service of the chat system: phones keep one WebSocket to it and send and receive
messages through it. The design (gateway, per-device inboxes, Cassandra tables, Redis registry) is in
chat-infra: `docs/PLAN.md` section 4 and `docs/ARCHITECTURE.md` section 5.

**Current state: the gateway, conversations and storing messages.** Same stack and layout as
[auth-service](https://github.com/jzviagin-chat-app/auth-service). The WebSocket at `/ws` is served by the
**gateway**: token check against auth-service's JWKS, the device registry and holder channel in Redis,
sign-outs, renewal and expiry, limits, and forwarding each device's requests one at a time to the
**chat module**, which answers `create_conversation` (1:1 conversations in Cassandra; the other user is
checked with auth-service) and `send` (the message is stored in the conversation's history, ✓ =
`result {msg_id, order_id}`; fan-out to the devices' inboxes and delivery come next).
Requirements, frames, close codes and the Redis messages: [docs/GATEWAY.md](docs/GATEWAY.md); the chat
module and the Cassandra manager: [docs/CHAT.md](docs/CHAT.md).

## Stack

Python 3.14, [uv](https://docs.astral.sh/uv/) (like npm + nvm in one: `pyproject.toml` is the
`package.json`, `uv.lock` the lockfile), async FastAPI on uvicorn, Pydantic v2 settings, redis-py
(asyncio), cassandra-driver, PyJWT, httpx (JWKS, auth's internal API), OpenTelemetry,
prometheus-client.
Checks: ruff (lint + format, like eslint + prettier), mypy strict (like `tsc --strict`), pytest.

## Layout

```
src/chat_service/
  main.py          app factory and lifespan; the only place that knows both gateway/ and chat/
  config.py        settings from env vars (every gateway timer and limit is one)
  api/             HTTP routes: health.py (/livez liveness + startup, /healthz readiness)
  core/            plumbing: logging.py (JSON lines), tracing.py, metrics.py (+ the server on 9100),
                   redis_manager.py (every Redis call: open/closed state, pub/sub, probe),
                   cassandra_manager.py (every Cassandra call: background connect, open/closed, probe),
                   log_dedup.py (de-duplicates a library's repeated log lines)
  gateway/         the socket layer (docs/GATEWAY.md)
    routes.py        WebSocket /ws
    hub.py           all sockets of the pod, heartbeat + revoked sweeps, holder channel, outage mode
    connection.py    one socket: auth, frame loop, renewal/expiry, forwarding
    tokens.py        JWT check, JWKS cache
    registry.py      Redis: conn:<device>, revoked:device:<device> (checks, sweep, scan)
    revoked_list.py  the pod's local list of signed-out devices
    rate_limit.py    token bucket
    protocol.py      frame types, error codes and messages, close codes
    backend.py       the chat backend interface (handle, available): the only way to chat
  chat/            the chat module (docs/CHAT.md)
    module.py        the handler given to the gateway: requests -> result / error
    conversation_id.py  the 1:1 conversation id (permanent formula)
    conversations.py Cassandra rows: conversations, conversation_members, user_conversations,
                     message_history
    devices.py       users' device lists for fan-out (devices:<user_id> in Redis, else auth-service)
    inbox.py         device inboxes: the one writer of device_inbox (plain inserts, timeout retries)
    users.py         auth-service's internal API: the user check and a user's devices
tests/             pytest; conftest.py holds the shared fixtures (real uvicorn + Redis, fake
                   auth-service, Cassandra fixtures); cql/schema.cql = the chat tables we use
```
`gateway/` and `chat/` never import each other (PLAN.md §4.1): they exchange plain dicts written down
in docs/GATEWAY.md §3, so the gateway can become its own service later.

## Run locally (Mac)

It needs Redis and Cassandra (from `compose.yaml`, Docker Desktop running) and auth-service running
locally on port 8000 (for its JWKS, its internal user check and to get a token; see auth-service's
README), using the same Redis db as `SHARED_REDIS_URL`: auth-service writes the `revoked:device:<id>`
keys (sign-outs) there. auth-service's `INTERNAL_API_TOKENS` must contain our `INTERNAL_API_TOKEN`.
```bash
cd "$(git rev-parse --show-toplevel)"
docker compose up -d                       # Redis 7.4 on :6379, Cassandra 5.0.9 on :9042 (stop: docker compose down)
docker compose ps                          # wait until cassandra is "healthy" (~1 min)
# The keyspace `chat` and its tables (again after every `docker compose down`: no volume):
docker compose exec cassandra cqlsh -e "CREATE KEYSPACE IF NOT EXISTS chat WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1}"
docker compose exec cassandra cqlsh -k chat -f /schema/schema.cql
uv sync                                    # creates .venv with exactly what uv.lock says
cp .env.example .env                       # SHARED_REDIS_URL, CASSANDRA_HOSTS, INTERNAL_API_TOKEN, ... for local use
uv run python -m chat_service.server --host 127.0.0.1 --port 8002
```
`/healthz` (readiness) answers 503 while Cassandra isn't available; `/livez` (liveness, startup) always
200. Chat unavailable for 10 s closes every socket with 1013 (docs/GATEWAY.md R7.6). Look at the
rows: `docker compose exec cassandra cqlsh -k chat -e "SELECT * FROM conversation_members"`.
Port 8002 so it can run next to auth-service. `chat_service.server` starts uvicorn with the same options
as the container (WebSocket size limits, proxy headers); plain `uvicorn chat_service.main:app --reload`
also works for quick edits, but without those limits. Then:
```bash
curl localhost:8002/healthz
curl localhost:9100/metrics               # Prometheus metrics, on their own port
npx wscat -c ws://localhost:8002/ws
> {"type":"auth","token":"<access token from auth-service>","protocol":1}
< {"type":"auth_ok","exp":...}
> {"type":"ping"}
< {"type":"pong"}
> {"type":"create_conversation","ref":1,"user_id":"<another user's id>"}
< {"type":"result","ref":1,"conv_id":"..."}
```

## Everyday commands (Mac)

Run all of these before every commit (CI runs the same ones):
```bash
cd "$(git rev-parse --show-toplevel)"
uv run ruff check .            # lint
uv run ruff format --check .   # formatting (`uv run ruff format .` fixes it)
uv run mypy                    # types
uv run pytest                  # unit tests (some need Redis and Cassandra, see below)
```
The gateway tests run against a real Redis on db 15, which they wipe: start it with
`docker compose up -d` and set `TEST_REDIS_URL=redis://localhost:6379/15` (in `.env`, or exported).
The Cassandra tests need `TEST_CASSANDRA_HOSTS=127.0.0.1` (port `TEST_CASSANDRA_PORT`, default 9042):
they create their own keyspace `chat_test` with the tables of `tests/cql/schema.cql` (never `chat`).
Without these variables those tests are skipped (`-rs` shows them). CI always runs them.
Add a dependency: `uv add <package>` (or `uv add --dev <package>` for tools). Commit `uv.lock` with it.

## Settings

All from env vars (a local `.env` file in development); see `src/chat_service/config.py`.

| Variable | Default | Meaning |
|---|---|---|
| `ENVIRONMENT` | `prod` | `dev` turns on the interactive API docs at `/docs` |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `POD_NAME` | the machine's hostname | `pod` in every log line, and the gateway id; set by `k8s/chat.yaml` |
| `SHARED_REDIS_URL` | required | Redis db shared with auth-service (`redis://redis:6379/2` in the cluster) |
| `JWKS_URL` | `http://auth:8000/auth/.well-known/jwks.json` | auth-service's public keys |
| `METRICS_PORT` | `9100` | Prometheus metrics port, inside the cluster only (the ingress routes only 8000) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (no tracing) | where traces go (`http://alloy.observability.svc:4317`) |
| `HEARTBEAT_INTERVAL_SECONDS` | `10` | how often `conn:` keys are refreshed and the holder channel is probed (3 s during a Redis outage) |
| gateway timers and limits | see docs/GATEWAY.md | `AUTH_TIMEOUT_SECONDS`, `RATE_LIMIT_PER_SECOND`, ... |
| `CASSANDRA_HOSTS` | `cassandra.chat-db.svc.cluster.local` | contact points, comma-separated |
| `CASSANDRA_PORT` | `9042` | |
| `CASSANDRA_KEYSPACE` | `chat` | |
| `CASSANDRA_USERNAME`, `CASSANDRA_PASSWORD` | unset (no login) | both or neither; in the cluster from Secret `chat-db` |
| Cassandra timers | see docs/CHAT.md C1 | `CASSANDRA_TIMEOUT_SECONDS` (2), `CASSANDRA_CONNECT_RETRY_SECONDS`, ... |
| `AUTH_INTERNAL_URL` | `http://auth:8000` | auth-service's internal API (the user check, device lists) |
| `INTERNAL_API_TOKEN` | required | the password sent in `X-Internal-Token`; in the cluster Secret `internal-api`, key `CHAT_SENDS` |
| `AUTH_INTERNAL_TIMEOUT_SECONDS` | `2` | per call to the internal API |
| `CHAT_UNAVAILABLE_GRACE_SECONDS` | `10` | chat unavailable this long: sockets closed with 1013, new ones refused (`CHAT_CHECK_INTERVAL_SECONDS` 1) |

## How deploys work

`.github/workflows/build-deploy.yml`:

| Event | What happens |
|---|---|
| Pull request | Lint, format check, types, tests, then builds the image (nothing is pushed or deployed) |
| Push to `main` | The same checks → builds the Arm image → pushes `ghcr.io/jzviagin-chat-app/chat-service:sha-<commit>` → opens/updates the PR **"Deploy chat-service sha-…"** in chat-infra (branch `deploy/chat-service`, bumps `k8s/chat.yaml`) |

Merging that PR in chat-infra deploys it: Argo CD rolls the new image out within ~3 minutes.
There's always at most one open deploy PR; each new push to main updates it to the latest build.

The image (`Dockerfile`): built with uv in a first stage, then only Python + the virtualenv + our code,
running as a non-root user. It starts with `python -m chat_service.server` (`src/chat_service/server.py`
holds the uvicorn options: WebSocket size limits, docs/GATEWAY.md R6.2). uvicorn trusts `X-Forwarded-For` only from the k3s pod network
(`10.42.0.0/16`, where the HAProxy ingress runs), so clients can't fake their IP.

### The pipeline's token

The deploy job opens the PR in chat-infra with the repo secret `INFRA_REPO_TOKEN`: a fine-grained personal
access token, resource owner `jzviagin-chat-app`, access to `chat-infra` only, permissions **Contents** and
**Pull requests**: Read and write. When it expires the deploy job fails: create a new one (GitHub → your
profile → Settings → Developer settings → Fine-grained personal access tokens) and replace the secret
(chat-service → Settings → Secrets and variables → Actions). It's a write credential: revoke it on GitHub if
it ever leaks.

## Notes

- **Arm builds:** the workflow uses GitHub's `ubuntu-24.04-arm` runners (free for public repos), so the
  image is native arm64 like the Oracle Ampere VMs.
- The ghcr package `chat-service` must stay **public**: the cluster pulls images without credentials.
