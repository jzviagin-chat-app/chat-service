# Chat module: requirements

The chat module (`src/chat_service/chat/`) owns conversations and messages (PLAN.md §4, §5.1 and
ARCHITECTURE.md §5.6 in chat-infra). It gets the frames the gateway forwards, as the envelope of
docs/GATEWAY.md §3 (`user_id` and `device_id` already verified by the gateway), and answers with frames.
It never imports `chat_service.gateway`; it has no sockets and no token checks. To the gateway it is a
"chat backend" (docs/GATEWAY.md §3): `async handle(envelope)` and `available()`; `main.py` plugs it in.

Its data is in Cassandra (keyspace `chat`, tables in chat-infra `manual/cassandra-schema.yaml`), reached
only through the generic `CassandraManager` (`core/cassandra_manager.py`, C1 below). Other users are
checked with auth-service's internal user check (ARCHITECTURE.md §5.4).

Every timer and limit below is a setting (env var in brackets, default after it): see
`src/chat_service/config.py`.

---

## 1. Requests and replies (ARCHITECTURE.md §5.6)

A request is a frame `{"type":"<operation>","ref":<chosen by the app>, …}`. The answer is one frame with
the same `ref`:
- `{"type":"result","ref":…, …}` on success;
- `{"type":"error","ref":…,"error":"<code>","message":"<human text>","trace_id":"<32 hex>"}` on failure
  (some errors add machine-readable fields, e.g. `field`). Apps branch on `error`, never on `message`.

A request without a `ref` is still handled; its answer then has no `ref`.

Error details (decided 2026-12-24):
- `message` is a fixed text per cause. With `ENVIRONMENT=dev` the exact cause is appended after `": "`
  (e.g. `user check failed: auth-service answered 401`, `user check failed: ConnectTimeout`,
  `storage unavailable: NoHostAvailable`). In prod (the default) only the fixed text. Never tokens,
  passwords or frame contents (only status codes and error type names).
- `trace_id`: the request's trace id (32 lowercase hex), taken from the envelope's `traceparent`
  (docs/GATEWAY.md §3), so the app can quote it and support can find the trace and the logs. Left out
  when the envelope has none.

Requests are dispatched by a table (request type → handler); its keys are the supported types.

| Type | Answer |
|---|---|
| `create_conversation` | §2 |
| `send` | §4 |

The gateway forwards only these types (docs/GATEWAY.md R7.5). Anything else that reaches the module
anyway gets no answer (`[]`).

Error codes: `invalid_request`, `unknown_user`, `not_member`, `too_large`, `bad_created_at`,
`unavailable`.

## 2. `create_conversation` (phase 9 step 4)

Request `{"type":"create_conversation","ref":…,"user_id":"<the other user>"}` →
`{"type":"result","ref":…,"conv_id":"<uuid>"}`. A 1:1 conversation between the caller (the envelope's
`user_id`) and `user_id`; `user_id` may be the caller (a chat with yourself).

### R1. The conversation id (permanent: never change it)
1. `conv_id` = a UUIDv8 made from SHA-256 over the 16 bytes of the namespace UUID
   `0045266c-9a87-42c3-b43e-7fab865881c3` followed by the UTF-8 bytes of `"<lower>:<higher>"`.
2. `<lower>` and `<higher>` are the two user ids sorted as UUIDs (by their 128-bit value, which is the
   same as their 16 bytes), each written in canonical lowercase form (`8-4-4-4-12`).
3. The first 16 bytes of the digest, with the version set to 8 (the high 4 bits of byte 6) and the RFC
   9562 variant (the high 2 bits of byte 8 = `10`).
4. A chat with yourself: `"<id>:<id>"`.
5. The same two people always get the same id, in either order: no pair table, no lookup; two parallel
   creates write the same rows. The id is not a secret (every later action checks membership).
6. A fixed test vector is in `tests/test_conversation_id.py`.

### R2. Validation
1. `user_id` missing (or not a string): `{"type":"error","ref":…,"error":"invalid_request",
   "field":"user_id","message":"user_id is missing"}`.
2. `user_id` not a UUID in the canonical form: the same with `"message":"user_id must be a UUID in
   lowercase 8-4-4-4-12 form, e.g. 0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f"`. Only the canonical form is
   accepted: 32 lowercase hex digits in groups of 8-4-4-4-12 with hyphens (decided 2026-12-23). Upper
   case, no hyphens, braces or `urn:uuid:` are refused, so every id has exactly one spelling.
3. Validation runs first: an invalid request touches neither Cassandra nor auth-service.

### R3. Flow
1. The Cassandra manager is not available (no session yet, or open; C1): `error unavailable` with
   message `storage unavailable` at once (no query, no auth call).
2. Read the members of `conv_id` (`conversation_members`). Both users present (self-chat: the one user):
   answer the `result` (no auth call, no write).
3. Otherwise, if the other user is not the caller, check them with auth-service:
   `GET {AUTH_INTERNAL_URL}/internal/users/{user_id}` with header `X-Internal-Token: INTERNAL_API_TOKEN`,
   timeout `AUTH_INTERNAL_TIMEOUT_SECONDS` (2).
   - `200` with `"status":"active"`: go on.
   - `404` with `{"error":"unknown_user"}`, or `200` with any other status (`blocked`, a future
     `deleted`, …): `error unknown_user` (answered alike: the caller learns nothing more; decided
     2026-12-23).
   - Anything else (`401`, `429`, `5xx`, a `404` without that error, a `200` whose body isn't a JSON
     object with a string `status`, a timeout, a network error): the check failed (`CHECK_FAILED`, a
     value, not an exception): `error unavailable` with message `user check failed`. No retry: the app
     retries.

   A chat with yourself skips the check (the caller's token was just verified).
4. `INSERT INTO conversations (conv_id, first_bucket) VALUES (?, ?) IF NOT EXISTS`, with
   `first_bucket` = the server's current UTC month as `YYYYMM` (e.g. `202612`): where the conversation's
   history starts. Never overwritten: an existing row keeps its `first_bucket`.
5. One LOGGED batch: `conversation_members` (`conv_id`, `user_id`, `role` = `'member'`, `joined_at` =
   now) and `user_conversations` (`user_id`, `conv_id`, `kind` = `'direct'`, `joined_at` = now; `title`
   left unset, so it reads as null) for both users; a chat with yourself writes one row in each.
6. Answer the `result`.
7. A repeat after a partial failure (4 done, 5 not) finds the members missing and redoes 3–5: 4 changes
   nothing, 5 writes the rows (an existing row's `joined_at` may be refreshed: accepted).
8. Any Cassandra error or timeout in 2, 4 or 5: `error unavailable` with message
   `storage unavailable`. One attempt per query, no retry
   inside the request (the app retries); the failure is counted by the manager (C1.3). Each query
   times out after `CASSANDRA_TIMEOUT_SECONDS` (2), well under the gateway's 10 s handler timeout.
9. No contacts check: any existing, active user can be added.

### R4. Privacy and observability
1. Logs never hold tokens, the internal password or frame contents; ids are logged as elsewhere
   (`conv_id`, user ids).
2. Metrics (port 9100, fixed label values only):
   - `chat_requests_total{type,outcome}`: `type` = `create_conversation` or `send`; `outcome` = `ok`,
     `invalid_request`, `unknown_user`, `unavailable`, and for `send` also `not_member`, `too_large`,
     `bad_created_at`;
   - `chat_user_checks_total{outcome}`: auth-service user checks: `active`, `blocked`, `other` (another
     status), `unknown`, `check_failed`;
   - `chat_cassandra_unavailable` (0/1): the Cassandra manager has no session yet or is open.
3. Traces: the request runs inside the gateway's span for the frame; the user check is a child span
   `auth.user_check`, each Cassandra query a child span `cassandra.execute` / `cassandra.batch` (the CQL
   text holds only `?` placeholders, never values).

## 3. Availability and health (decided 2026-12-23)
1. `available()` is true while the Cassandra manager has a session and is not open (C1): before the
   first connection and during an outage it is false. A plain read, called often by the gateway.
2. What the gateway does with it (docs/GATEWAY.md R7.6): `/healthz` (readiness) is 503 whenever chat is
   unavailable; after 10 s unavailable in a row every socket is closed with 1013 and new ones are
   refused until it is available again. A shorter blip only gives `unavailable` replies.
3. `GET /livez` (liveness and startup) is always 200 once the app has started: nothing the chat module,
   Redis or Cassandra does restarts the pod.

## 4. `send` (phase 9 step 5)

Request `{"type":"send","ref":…,"conv_id":…,"msg_id":…,"created_at":…,"payload_ver":…,"payload":…}` →
`{"type":"result","ref":…,"msg_id":"<the request's msg_id>","order_id":"<uuid>"}` = ✓ (stored in the
history; ARCHITECTURE.md §5.6). Fan-out to inboxes comes in step 6, delivery in step 7.

### S1. The order id
1. `order_id` = a new UUIDv7 (`uuid.uuid7()`, server time), made once, when the handler starts (before
   validation). Conversations are sorted by it; `created_at` is only shown.
2. The history month bucket = the month (UTC) of `order_id`'s timestamp (its first 48 bits, Unix ms), as
   `YYYYMM`.

### S2. Validation (in this order; the first failure answers)
1. `conv_id`: missing or not a string → `invalid_request`, `"field":"conv_id"`, `conv_id is missing`;
   not a canonical lowercase UUID (as R2.2) → `conv_id must be a UUID in lowercase 8-4-4-4-12 form, …`.
2. `msg_id`: missing / not a string → `msg_id is missing`; not canonical, or not version 7 →
   `msg_id must be a UUIDv7 in lowercase 8-4-4-4-12 form, …` (`"field":"msg_id"`).
3. `created_at`: a JSON integer, milliseconds since 1970-01-01 UTC (`true` / `false`, floats and strings
   are refused) → else `created_at must be an integer: milliseconds since 1970-01-01 UTC`.
4. `payload_ver`: a JSON integer from 1 to 2³¹−1 (a Cassandra `int`) → else
   `payload_ver must be an integer from 1 to 2147483647`.
5. `payload` missing or not a string → `invalid_request`, `"field":"payload"`,
   `payload must be a base64 string (standard, padded)`.
6. The limit counts the **base64 text**, not the decoded bytes (decided 2026-12-29): `payload` longer
   than 512 KiB of base64 text (524,288 characters; ≈ 384 KiB decoded) → `error too_large`
   (`payload is over 512 KiB of base64 text`). Checked here, before decoding (the expensive part), so an
   over-long payload is `too_large` even if it isn't valid base64. Why 512 KiB: the largest text
   message (65,536 characters × 4 bytes in UTF-8 = 256 KiB, plus a little encryption overhead) is
   ≈ 341 KiB in base64; 512 KiB is that with 1.5× headroom.
7. `payload` not in standard base64 (alphabet `A–Z a–z 0–9 + /`, padded with `=`, strict: no whitespace,
   no missing or extra padding, nothing after the padding; the URL-safe alphabet is refused) → the
   `invalid_request` of 5. An empty string is an empty payload.
8. Then: `created_at` more than 24 h before or after the server's time → `error bad_created_at`
   (`created_at is more than 24 h from server time`); exactly 24 h is accepted.
9. A refused request touches nothing (no Cassandra query).

### S3. Flow
1. The Cassandra manager is not available → `error unavailable`, `storage unavailable`, at once.
2. Read the members of `conv_id` (`conversation_members`, the same read as R3.2). The caller (the
   envelope's `user_id`) is not one of them, or there is no such conversation → `error not_member`
   (`not a member of this conversation`). The other member's status is not checked (a blocked or
   deleted recipient is not an error).
3. One plain `INSERT` into `message_history`: `conv_id`, `month_bucket` (S1.2), `order_id`, `msg_id`,
   `sender_user_id` = the envelope's `user_id`, `sender_device_id` = the envelope's `device_id`,
   `payload_ver`, `payload` (the decoded bytes), `created_at` (the app's time, as a timestamp).
   No dedup: a resend is stored again with a new `order_id` (the apps drop known `msg_id`s).
4. Answer the `result`.
5. Any Cassandra error or timeout in 2 or 3 → `error unavailable`, `storage unavailable` (dev: the cause
   appended, §1); one attempt, no retry (the app keeps the message in its outbox and resends).

### S4. Privacy and observability
1. Logged per stored message: `message stored` with `conv_id`, `msg_id`, `order_id`. Never the payload
   or `created_at`.
2. Metrics: `chat_requests_total{type="send"}` (R4.2); traces as R4.3.
3. Frame size: the gateway's limit after `auth` is 520 KiB (docs/GATEWAY.md R6.2): the largest payload
   (512 KiB of base64 text) + 8 KiB for the other fields (~250 bytes in a send frame).

---

## C1. `CassandraManager` (`core/cassandra_manager.py`)

Generic infrastructure, like the `RedisManager` (docs/GATEWAY.md R8): it knows Cassandra, not tables,
conversations or users. It owns the driver (cluster and session), the prepared statements, an open/closed
state ("is Cassandra reachable") and a probe, and decides that state alone. Callers call its generic API
(`execute`, `execute_batch`) and decide what a failure means (the chat module answers `unavailable`).

1. **First connection in the background.** Startup does not wait for Cassandra and never fails because
   of it: a task connects (`CASSANDRA_HOSTS`, `CASSANDRA_PORT`, keyspace `CASSANDRA_KEYSPACE`, user
   `CASSANDRA_USERNAME` / `CASSANDRA_PASSWORD` when set) and retries every
   `CASSANDRA_CONNECT_RETRY_SECONDS` (2) until it succeeds (new pods are blocked by the NetworkPolicy for
   a few seconds; Cassandra may be starting). Each failed attempt's driver objects are shut down. Logged:
   one `waiting for cassandra` line at the first failure (its error type), then one
   `cassandra: connected` line with `seconds` and `attempts` (no line per attempt). `has_session` tells
   whether the first connection succeeded (the session stays, the driver reconnects it); `available` =
   has a session and not open. Until then every call
   raises `CassandraUnavailable` at once.
2. **Calls.** `execute(cql, params)` runs one statement and returns its rows as dicts (an LWT's row has
   `[applied]`); `execute_batch([(cql, params), …])` runs one LOGGED batch. Statements are prepared once
   per process (on first use) and reused. Consistency `LOCAL_QUORUM`, serial consistency `LOCAL_SERIAL`,
   timeout `CASSANDRA_TIMEOUT_SECONDS` (2) per call. No retries inside a call.
3. **Open / closed.** While open, every call raises `CassandraUnavailable` at once, without touching
   Cassandra. It opens on the first of (the `reason` given to listeners):
   - `failures`: `CASSANDRA_FAILURE_THRESHOLD` (3) calls in a row failed (an error or a timeout: raised as
     `CassandraCallFailed`); a success resets the count;
   - `probe_failed`: a probe failed.

   Logged once per outage: `cassandra: open` (with the reason), one `cassandra probe failed` at the
   first failed probe of the outage (not at every probe), and `cassandra: closed` when it ends.
4. **The probe:** `SELECT release_version FROM system.local` every `CASSANDRA_PROBE_INTERVAL_SECONDS`
   (10), every `CASSANDRA_OUTAGE_PROBE_INTERVAL_SECONDS` (1) while open, starting after the first
   connection. A probe that succeeds while open closes it (`recovered`); only the probe closes it.
   **Recovery time:** the driver retries a node it saw go down every 1–2 s (a random delay per attempt,
   so pods don't retry in step; never gives up), and the probe runs every 1 s while open: once
   Cassandra accepts connections again, calls work within about 3 s. (Cassandra itself takes ~1 min
   to start.)
5. **Listeners** (`on_state_changed(listener)`, `listener(open, reason)`) are plain functions, called on
   every change; one that raises is logged (type and location only) and skipped.
6. **Never blocks the event loop.** The driver does its I/O on its own thread (the libev reactor, which
   the driver's wheels include); a query's result is handed to the event loop with
   `loop.call_soon_threadsafe`. Connecting, preparing and shutting down block, so they run in
   `asyncio.to_thread`. Its loops never die: an unexpected error is logged (type and location), then a
   1 s pause, then it goes on.
7. **Shutdown:** the loops stop, then the cluster is shut down (in a thread).
8. **The driver's own logs are kept, without floods** (decided 2026-12-23; lock and cap 2026-12-24). During an outage the driver
   logs the same failure every second or two. A generic filter (`core/log_dedup.py`, `RepeatFilter`),
   installed by the manager on the `cassandra` loggers:
   - the first record of a message (same logger + same message template) passes, with its traceback;
   - repeats are dropped for 5 min (from the last one that passed);
   - after that the next one passes with ` (repeated N times)` added (N = the dropped ones);
   - different messages are never suppressed by each other;
   - it is reset when the manager closes (Cassandra back), so the next outage starts fresh;
   - thread-safe (a lock around filtering and reset: the driver logs from its own threads);
   - bounded: at most 1000 remembered messages; when full, entries whose window has passed are
     dropped first, then the oldest.
   The manager's own `cassandra: open` / `cassandra: closed` lines are not filtered.
