# Chat module: requirements

The chat module (`src/chat_service/chat/`) owns conversations and, later, messages (PLAN.md §4, §5.1 and
ARCHITECTURE.md §5.6 in chat-infra). It gets the frames the gateway forwards, as the envelope of
docs/GATEWAY.md §3 (`user_id` and `device_id` already verified by the gateway), and answers with frames.
It never imports `chat_service.gateway`; it has no sockets and no token checks.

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
- `{"type":"error","ref":…,"error":"<code>","message":"<human text>"}` on failure (some errors add
  machine-readable fields, e.g. `field`). Apps branch on `error`, never on `message`.

A request without a `ref` is still handled; its answer then has no `ref`.

| Type | Answer |
|---|---|
| `create_conversation` | §2 |
| `send` | `error unavailable` until step 5 (messages are not built yet) |

The gateway forwards only these types (docs/GATEWAY.md R7.5). Anything else that reaches the module
anyway gets no answer (`[]`).

Error codes: `invalid_request`, `unknown_user`, `unavailable`.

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
2. `user_id` not a UUID: the same with `"message":"user_id is not a UUID"`. Any form Python's `uuid.UUID`
   accepts for a string counts as a UUID (upper case, braces, `urn:uuid:`); the id is always used in its
   canonical form.
3. Validation runs first: an invalid request touches neither Cassandra nor auth-service.

### R3. Flow
1. The Cassandra manager is open or not connected yet (C1): `error unavailable` at once (no query, no
   auth call).
2. Read the members of `conv_id` (`conversation_members`). Both users present (self-chat: the one user):
   answer the `result` (no auth call, no write).
3. Otherwise, if the other user is not the caller, check them with auth-service:
   `GET {AUTH_INTERNAL_URL}/internal/users/{user_id}` with header `X-Internal-Token: INTERNAL_API_TOKEN`,
   timeout `AUTH_INTERNAL_TIMEOUT_SECONDS` (2).
   - `404` with `{"error":"unknown_user"}`, or `200` with `"status":"blocked"`: `error unknown_user`
     (a blocked user is answered like an unknown one: the caller learns nothing more).
   - `200` with `"status":"active"`: go on.
   - Anything else (`401`, `429`, `5xx`, a `404` without that error, a `200` with another status or a
     body that isn't the expected JSON, a timeout, a network error): `error unavailable`. No retry: the
     app retries.

   A chat with yourself skips the check (the caller's token was just verified).
4. `INSERT INTO conversation_seq (conv_id, last_seq, first_bucket) VALUES (?, 0, ?) IF NOT EXISTS`, with
   `first_bucket` = the server's current UTC month as `YYYYMM` (e.g. `202612`). Never overwritten: an
   existing row keeps its `last_seq` and `first_bucket` (a repeated create never resets the numbering).
5. One LOGGED batch: `conversation_members` (`conv_id`, `user_id`, `role` = `'member'`, `joined_at` =
   now) and `user_conversations` (`user_id`, `conv_id`, `kind` = `'direct'`, `joined_at` = now; `title`
   left unset, so it reads as null) for both users; a chat with yourself writes one row in each.
6. Answer the `result`.
7. A repeat after a partial failure (4 done, 5 not) finds the members missing and redoes 3–5: 4 changes
   nothing, 5 writes the rows (an existing row's `joined_at` may be refreshed: accepted).
8. Any Cassandra error or timeout in 2, 4 or 5: `error unavailable`. One attempt per query, no retry
   inside the request (the app retries); the failure is counted by the manager (C1.3). Each query
   times out after `CASSANDRA_TIMEOUT_SECONDS` (2), well under the gateway's 10 s handler timeout.
9. No contacts check: any existing, active user can be added.

### R4. Privacy and observability
1. Logs never hold tokens, the internal password or frame contents; ids are logged as elsewhere
   (`conv_id`, user ids).
2. Metrics (port 9100, fixed label values only):
   - `chat_requests_total{type,outcome}`: `type` = `create_conversation` or `send`; `outcome` = `ok`,
     `invalid_request`, `unknown_user`, `unavailable`;
   - `chat_user_checks_total{outcome}`: auth-service user checks: `active`, `blocked`, `unknown`, `error`;
   - `chat_cassandra_unavailable` (0/1): the Cassandra manager is open or not connected yet.
3. Traces: the request runs inside the gateway's span for the frame; the user check is a child span
   `auth.user_check`, each Cassandra query a child span `cassandra.execute` / `cassandra.batch` (the CQL
   text holds only `?` placeholders, never values).

## 3. Health
1. `healthy()` (used by `/healthz`) is true once the first Cassandra connection has succeeded, and stays
   true afterwards even when Cassandra goes down (requests then get `unavailable`; taking the pod out of
   the Service wouldn't help: every pod uses the same Cassandra, and the sockets would move for nothing).
2. `GET /livez` (liveness) is always 200: nothing the chat module or Redis does can restart the pod.
3. `GET /healthz` (startup and readiness) is 503 until startup is done (Redis and the first revoked scan,
   docs/GATEWAY.md R9.1: the app answers nothing before that) and `healthy()` is true.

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
   a few seconds; Cassandra may be starting). Each failed attempt is logged (error type only) and its
   driver objects are shut down. `connected` tells whether the first connection succeeded (used for
   health, §3). Until then every call raises `CassandraUnavailable` at once.
2. **Calls.** `execute(cql, params)` runs one statement and returns its rows as dicts (an LWT's row has
   `[applied]`); `execute_batch([(cql, params), …])` runs one LOGGED batch. Statements are prepared once
   per process (on first use) and reused. Consistency `LOCAL_QUORUM`, serial consistency `LOCAL_SERIAL`,
   timeout `CASSANDRA_TIMEOUT_SECONDS` (2) per call. No retries inside a call.
3. **Open / closed.** While open, every call raises `CassandraUnavailable` at once, without touching
   Cassandra. It opens on the first of (the `reason` given to listeners):
   - `failures`: `CASSANDRA_FAILURE_THRESHOLD` (3) calls in a row failed (an error or a timeout: raised as
     `CassandraCallFailed`); a success resets the count;
   - `probe_failed`: a probe failed.
4. **The probe:** `SELECT release_version FROM system.local` every `CASSANDRA_PROBE_INTERVAL_SECONDS`
   (10), every `CASSANDRA_OUTAGE_PROBE_INTERVAL_SECONDS` (3) while open, starting after the first
   connection. A probe that succeeds while open closes it (`recovered`); only the probe closes it.
5. **Listeners** (`on_state_changed(listener)`, `listener(open, reason)`) are plain functions, called on
   every change; one that raises is logged (type and location only) and skipped.
6. **Never blocks the event loop.** The driver does its I/O on its own thread (the libev reactor, which
   the driver's wheels include); a query's result is handed to the event loop with
   `loop.call_soon_threadsafe`. Connecting, preparing and shutting down block, so they run in
   `asyncio.to_thread`. Its loops never die: an unexpected error is logged (type and location), then a
   1 s pause, then it goes on.
7. **Shutdown:** the loops stop, then the cluster is shut down (in a thread).
