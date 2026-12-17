# chat-service — Claude Code context

The real-time messaging service (WebSockets). Part of the chat system in GitHub org `jzviagin-chat-app`; the
**system design lives in chat-infra** and is kept in `.context/chat-infra/` by the SessionStart hook
(`.claude/hooks/load-design.sh`).

## System design (shared, loaded from chat-infra)
@.context/chat-infra/docs/ARCHITECTURE.md
@.context/chat-infra/docs/PLAN.md

## Current state of this repo
- Stack and layout of `auth-service` (Python 3.14, uv, async FastAPI, `src/chat_service/`; ruff + mypy
  strict + pytest in CI, JSON logs, traces, Prometheus metrics on port 9100). See README.md for the layout,
  settings and commands.
  Look at https://github.com/jzviagin-chat-app/auth-service for the conventions.
- **Gateway built** (`gateway/`): `/ws` with token check (JWKS), registry and holder channel in Redis db 2,
  sign-outs, renewal/expiry, limits, outage mode, forwarding one frame at a time to the chat handler.
  Requirements and the written schema (frames, close codes, envelope, Redis messages): `docs/GATEWAY.md`.
  Keep it in step with the code.
- `chat/` is a stub (`send` → `unavailable`). Next: messaging (PLAN.md §4, data model §5.1,
  `docs/CASSANDRA.md` in chat-infra), contracts in ARCHITECTURE.md section 5.
- `gateway/` and `chat/` never import each other; only `main.py` wires them.
- Deployed as `k8s/chat.yaml` in chat-infra (2 pods on workers). Needs env `SHARED_REDIS_URL`
  (`redis://redis:6379/2`); `JWKS_URL` defaults to the in-cluster auth Service. Metrics on port 9100
  (`METRICS_PORT`), never on 8000: the ingress routes `/` to 8000, so everything there is public.
- Before every commit run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
  (the gateway tests need Redis: `docker compose up -d` and `TEST_REDIS_URL`, see README).

## E2E
No automated e2e suite yet; e2e = the running gateway over a real WebSocket with real tokens from a local
auth-service (Mac). Both services must use ONE Redis (sign-out pushes go through it): use this repo's.
```bash
# Mac, terminal 1: Redis (this repo) + Postgres (auth-service), then auth-service on 8001
cd "$(git rev-parse --show-toplevel)" && docker compose up -d              # Redis :6379
cd ../auth-service && docker compose up -d postgres && uv run alembic upgrade head   # NOT its redis
uv run uvicorn auth_service.main:app --port 8001 > /tmp/auth-e2e.log 2>&1 &
# Mac, terminal 2: the gateway on 8002, metrics on 9102 (same uvicorn options as the container)
cd "$(git rev-parse --show-toplevel)" && uv sync
ENVIRONMENT=dev POD_NAME=e2e-gw SHARED_REDIS_URL=redis://localhost:6379/2 METRICS_PORT=9102 \
  JWKS_URL=http://localhost:8001/auth/.well-known/jwks.json \
  uv run python -m chat_service.server --host 127.0.0.1 --port 8002
```
- **Tokens:** auth's `otp/request` → code from `grep '"fake sms' /tmp/auth-e2e.log` → `otp/verify`
  (→ `register`), a new `+97250999XXXX` per run (`docker compose exec redis redis-cli -n 0 flushdb` resets
  auth's limits).
- **Client:** any WebSocket client (`uv run --with websockets python …`, or
  `npx wscat -c ws://localhost:8002/ws`); first frame `{"type":"auth","token":"…","protocol":1}`.
  Redis: `docker compose exec redis redis-cli -n 2`.
- **Checks:** auth_ok + `conn:<did>`; 4001/4002/4005; `POST /auth/logout` → `signed_out` 4004; reconnect
  revoked → 4004; `PUBLISH gateway:e2e-gw '{"type":"close_device","device_id":"…"}'` → 4004; renewal after
  `token/refresh`; ping/pong, `send` → `unavailable`+ref; flood → `rate_limited` ×10, 4007; a message above
  64 KiB + 1 KiB → 1009; second socket → 4006 (a second gateway on 8003 with another POD_NAME/METRICS_PORT
  for cross-pod); Redis outage (`docker compose stop redis` / `start`) → `auth_required` for tokens >120 s
  old, `resync` after recovery; `curl localhost:9102/metrics` (8002/metrics → 404).
- **Expiry:** run auth with `ACCESS_TOKEN_TTL_SECONDS=30` and the gateway with `RENEWAL_GRACE_SECONDS=10`.
- **Tracing:** auth's `docker compose --profile tracing up -d jaeger` +
  `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317`, UI on :16686.
- **Stop:** Ctrl-C / `pkill -f 'chat_service.server'`, `docker compose down` in both repos.
- Note: in dev auth-service makes a new signing key on every restart, so old tokens stop working.

## Working with the owner
- The owner is learning Python (coming from Node.js): explain the why, with Node equivalents and trade-offs.
  **Don't guess** facts or UI; say when unsure. One step at a time; do only what was asked; explain a step
  before building it.
- `main` is protected (PRs only, admins included): work on a branch, open a PR; the owner merges.
- Commands for the owner: root-anchored (`cd "$(git rev-parse --show-toplevel)"`) and say which machine.

## Rules for this repo
- Async everywhere; never block the event loop (thousands of sockets share it).
- Only rebuildable state in Redis. Never log message contents, tokens or phone numbers.
- Retry the first Cassandra/Redis connection: new pods are blocked by the NetworkPolicy for a few seconds.
- Deploys: merging to `main` builds the image and opens a "Deploy chat-service" PR in chat-infra.
- **A component with state owns its decisions; callers only report what happened.** E.g. a circuit breaker:
  every call goes through `breaker.call(fn)` (skip if open, timeout, catch the known exceptions, count
  failures), and special cases are reported as fixed events (`breaker.report(Event.MARKER_MISSING)`); the
  breaker alone decides to open or close. No public `trip()` / `close()` that callers flip by hand.
  **To do (debt, before phase 9 step 5):** one `RedisLink` (replacing `gateway/breaker.py` and
  `gateway/channel.py`) owns the outage state (open/closed), the pub/sub connection (connect, subscribe,
  reconnect on its own every 3 s) and the probe. Others only report: the registry's Redis calls go through
  `call(fn)`; the heartbeat reports `MARKER_MISSING` / `KEYS_REWRITTEN`; it emits `recovered` (the hub then
  sends `resync`). The channel handler becomes a plain `def` (hand off, never await). The heartbeat keeps only
  `conn:` refreshes, replaced sockets and the marker read; `trip` / `close` / `ensure_subscribed` /
  `reconnect` / `_wait_for_restart` leave the hub. Same behaviour: the unit tests and the outage e2e must
  pass unchanged. The chat module's breakers (steps 4–5) start this way.

## Keeping the design current
If a change affects another service, a contract (WebSocket messages, Redis keys/channels, token use), the chat
tables, the infra or a decision in PLAN.md, update `.context/chat-infra/docs/ARCHITECTURE.md` / `PLAN.md` on a
branch there (with a change-log row) and tell the owner how to push it. Run `/sync-design` before finishing a task.
