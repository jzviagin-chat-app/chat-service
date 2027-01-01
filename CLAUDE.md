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
- **Chat module** (`chat/`, phase 9 steps 4–6): `create_conversation` (computed 1:1 `conv_id`, auth's user
  check, `conversations` / `conversation_members` / `user_conversations` in Cassandra); `send`
  (membership check, the history row, then fan-out, ✓ = `result {msg_id, order_id}`
  only after every inbox is written; a resend in the same month (same `msg_id` + sender, found through
  the SAI index on `message_history(msg_id)`) reuses its `order_id` and writes no second history row;
  a `msg_id` used this month in the conversation by another sender → `invalid_request` `field: msg_id`,
  nothing written;
  `order_id` = a UUIDv7 made per send, its month = the history bucket; `payload` = base64, ≤ 512 KiB of
  base64 text (≈ 384 KiB decoded); `created_at` = epoch ms within ±24 h; the gateway's frame limit after
  `auth` is 520 KiB).
  Fan-out (step 6, `docs/CHAT.md` §5): device lists of every member (`chat/devices.py`:
  `GETEX devices:<user_id> EX 86400` through chat's own RedisManager instance, else auth's
  `/internal/users/{id}/devices`; `404` = no devices), minus the sending device (the ✓ proves it has
  the message); one plain idempotent INSERT per device into `device_inbox` (`chat/inbox.py`, its only
  writer; key `(device_id), conv_id, sender_user_id, msg_id, kind`, TTL 30 days, LeveledCompaction;
  timeout → the same insert again, at most 10). Device list failed → `unavailable` `device list
  failed`; inbox write failed → `storage unavailable`. `device_sync` exists for step 7 (unused). Every
  request has a time budget: `timeout_ms` from the gateway's envelope,
  capped at 10 s, minus 500 ms → `deadline exceeded` (`docs/CHAT.md` §6).
  All Cassandra access through the generic `core/cassandra_manager.py`. Requirements:
  `docs/CHAT.md`; keep it in step with the code. Next: step 7, deliver + sync (publish to the holders,
  `deliver` frames, "everything after my cursor", acks; PLAN.md §4.3, ARCHITECTURE.md §5.6).
- The gateway already treats chat as a separate service: it talks to it only through the chat backend
  (`gateway/backend.py`: `handle`, `available`). Chat unavailable 10 s in a row → every socket closed
  with 1013 and new ones refused until it is back (GATEWAY.md R7.6).
- Health: `/livez` (liveness + startup) always 200 once started (Redis + revoked scan); `/healthz`
  (readiness only) 200 while chat is available (Cassandra connected and not open), else 503.
- Cassandra recovery: the driver retries a node every 1–2 s (jittered, never gives up) and the manager's
  probe runs every 1 s while open, so calls work ~3 s after Cassandra accepts connections again. The
  driver's own logs are de-duplicated (`core/log_dedup.py`: first passes, repeats dropped 5 min).
- `gateway/` and `chat/` never import each other; only `main.py` wires them.
- Deployed as `k8s/chat.yaml` in chat-infra (2 pods on workers). Needs env `SHARED_REDIS_URL`
  (`redis://redis:6379/2`) and `INTERNAL_API_TOKEN` (Secret `internal-api`, key `CHAT_SENDS`), plus
  `CASSANDRA_USERNAME` / `CASSANDRA_PASSWORD` (Secret `chat-db`); `JWKS_URL`, `AUTH_INTERNAL_URL` and
  `CASSANDRA_HOSTS` default to the in-cluster Services. Metrics on port 9100
  (`METRICS_PORT`), never on 8000: the ingress routes `/` to 8000, so everything there is public.
- Before every commit run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
  (the gateway tests need Redis, the Cassandra tests Cassandra: `docker compose up -d`, `TEST_REDIS_URL`
  and `TEST_CASSANDRA_HOSTS=127.0.0.1`, see README).

## E2E
No automated e2e suite yet; e2e = the running service over a real WebSocket with real tokens from a local
auth-service (Mac). Both services must use ONE Redis (sign-out pushes go through it): use this repo's.
auth-service's `INTERNAL_API_TOKENS` must contain chat's `INTERNAL_API_TOKEN` (the user check).
```bash
# Mac, terminal 1: Redis + Cassandra (this repo) + Postgres (auth-service), then auth-service on 8001
cd "$(git rev-parse --show-toplevel)" && docker compose up -d   # Redis :6379, Cassandra :9042 (~1 min to "healthy")
docker compose exec cassandra cqlsh -e "CREATE KEYSPACE IF NOT EXISTS chat WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1}"
docker compose exec cassandra cqlsh -k chat -f /schema/schema.cql   # tests/cql/schema.cql
cd ../auth-service && docker compose up -d postgres && uv run alembic upgrade head   # NOT its redis
uv run uvicorn auth_service.main:app --port 8001 > /tmp/auth-e2e.log 2>&1 &   # its .env: INTERNAL_API_TOKENS
# Mac, terminal 2: chat-service on 8002, metrics on 9102 (same uvicorn options as the container)
cd "$(git rev-parse --show-toplevel)" && uv sync
ENVIRONMENT=dev POD_NAME=e2e-gw SHARED_REDIS_URL=redis://localhost:6379/2 METRICS_PORT=9102 \
  JWKS_URL=http://localhost:8001/auth/.well-known/jwks.json \
  CASSANDRA_HOSTS=127.0.0.1 AUTH_INTERNAL_URL=http://localhost:8001 INTERNAL_API_TOKEN=dev-only-internal-token \
  uv run python -m chat_service.server --host 127.0.0.1 --port 8002
```
(`dev-only-internal-token` is in auth-service's `.env.example` `INTERNAL_API_TOKENS`; change both together.)
- **Tokens:** auth's `otp/request` → code from `grep '"fake sms' /tmp/auth-e2e.log` → `otp/verify`
  (→ `register`), a new `+97250999XXXX` per run (`docker compose exec redis redis-cli -n 0 flushdb` resets
  auth's limits).
- **Client:** any WebSocket client (`uv run --with websockets python …`, or
  `npx wscat -c ws://localhost:8002/ws`); first frame `{"type":"auth","token":"…","protocol":1}`.
  Redis: `docker compose exec redis redis-cli -n 2`.
- **Chat checks:** `/healthz` 503 while Cassandra isn't available (before the first connection and in
  an outage), `/livez` always 200; `create_conversation` with a
  second registered user → `result {conv_id}` (= the formula, `tests/test_conversation_id.py`), rows in
  `docker compose exec cassandra cqlsh -k chat -e "SELECT * FROM conversation_members"` (also
  `conversations`: `first_bucket` = this month; `user_conversations`); a repeat → same id,
  no change (`first_bucket` kept); self-chat → one member row; unknown / blocked user → `unknown_user`; bad
  `user_id` (also upper case / no hyphens) → `invalid_request`; auth down or wrong `INTERNAL_API_TOKEN` →
  `unavailable`; `docker compose stop cassandra` → `unavailable` at once (manager opens), `/healthz` 503,
  after 10 s every socket gets `error unavailable` + 1013 and new sockets are refused the same way (one
  `chat down` log line, `gateway_chat_down` 1); `start` → once Cassandra accepts connections, ~3 s until
  `/healthz` 200 and sockets are accepted (`chat up`); driver warnings appear once, not per retry;
  unknown type with `ref` → `unknown_type`, without → nothing.
- **Send checks:** `send {conv_id, msg_id (a new UUIDv7), created_at (now in epoch ms), payload_ver 1,
  payload (base64)}` by a member → `result {msg_id, order_id}`, the row in `docker compose exec cassandra
  cqlsh -k chat -e "SELECT conv_id, month_bucket, order_id, msg_id, sender_user_id, sender_device_id,
  payload_ver, created_at FROM message_history"` (`month_bucket` = this month, sender ids = the token's
  `sub` / `did`, `created_at` = the sent time); a repeat → the same `order_id`, no second row; the other
  member sending the same `msg_id` → `invalid_request` `field: msg_id` (`msg_id already used …`), no
  history row, no inbox rows; a user outside
  the conversation (or an unknown `conv_id`) → `not_member`; a payload of exactly 524,288 base64
  characters (512 KiB of text, 393,216 bytes decoded) → `result`, the next valid length (524,292) →
  `too_large`; `created_at` 25 h off → `bad_created_at`; bad fields (msg_id
  version 4, `created_at` as a string / `true`, `payload_ver` 0, unpadded or URL-safe base64) →
  `invalid_request` + `field`; `docker compose stop cassandra` → `unavailable`; the log has `message
  stored` with `conv_id` / `msg_id` / `order_id` / `duplicate` and never the payload or `created_at`;
  `chat_requests_total{type="send"}` on :9102.
- **Fan-out checks** (after re-running `schema.cql` on the `chat` keyspace: it adds `device_inbox`,
  `device_sync` and the `msg_id` index, and drops `inbox_by_device`):
  a send in a chat between two registered users → one inbox row per device of both users except the
  sending device (it has no row; the sender's other devices do): `docker compose exec cassandra cqlsh -k
  chat -e "SELECT device_id, conv_id, sender_user_id, msg_id, kind, order_id FROM device_inbox"`
  (`msg_id` / `order_id` = the `result`'s, `kind` = `message`); a resend of the same `msg_id` in the
  same month → the same `order_id` in the `result`, no second `message_history` row, still one inbox
  row per device, the log line `message stored` with `duplicate: true`; the other member sending that
  `msg_id` → `invalid_request` `field: msg_id`, no new `device_inbox` rows;
  `devices:<user_id>` in Redis db 2 is read and its TTL renewed to ~86400 (`TTL devices:<id>`), and a
  missing key makes chat ask auth (auth writes the key); a self-chat → only your other devices (none →
  no row, still `result`); auth down / wrong `INTERNAL_API_TOKEN` with no
  key → `unavailable` (`device list failed` in dev); Redis stopped → lists come from auth, the send
  still succeeds; `docker compose stop cassandra` → `unavailable`; the log line `message stored` has
  `devices` (the count); Redis manager log lines carry `manager` (`gateway` / `chat`);
  `chat_device_lists_total`, `chat_inbox_writes_total`, `chat_inbox_timeouts_total` on :9102.
- **Gateway checks:** auth_ok + `conn:<did>`; 4001/4002/4005; `POST /auth/logout` → `signed_out` 4004; reconnect
  revoked → 4004; `PUBLISH gateway:e2e-gw '{"type":"close_device","device_id":"…"}'` → 4004; renewal after
  `token/refresh`; ping/pong; flood → `rate_limited` ×10, 4007; a frame above 520 KiB → `frame_too_large`,
  a message above 520 KiB + 1 KiB → 1009; second socket → 4006 (a second gateway on 8003 with another POD_NAME/METRICS_PORT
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
- **`async def` only for functions that really wait** (Redis, network, sleep, a lock, awaiting a task).
  Everything that returns right away is a plain `def`: state reads, registering listeners, event callbacks,
  handing work off with `spawn` / a task (e.g. the holder-channel handler and the Redis state handler).
  Exception: an `async def` required by an interface stays async (FastAPI routes, where a plain `def` runs
  in a thread pool; the chat handler type, which later handlers will await in).
- An interface (Protocol) is defined once, next to its implementation (or in a shared file if several
  implement or use it), never copied per consumer; prefer taking the real class.
- **Infrastructure managers are generic** (e.g. `core/redis_manager.py`): no business logic, no keys or
  devices; they own their own state (open/closed, connections, probes) and decide it alone. Others call
  their generic API and make the business decisions (e.g. the gateway decides outage mode).

## Keeping the design current
If a change affects another service, a contract (WebSocket messages, Redis keys/channels, token use), the chat
tables, the infra or a decision in PLAN.md, update `.context/chat-infra/docs/ARCHITECTURE.md` / `PLAN.md` on a
branch there (with a change-log row) and tell the owner how to push it. Run `/sync-design` before finishing a task.
