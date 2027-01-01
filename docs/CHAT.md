# Chat module: requirements

The chat module (`src/chat_service/chat/`) owns conversations and messages (PLAN.md §4, §5.1 and
ARCHITECTURE.md §5.6 in chat-infra). It gets the frames the gateway forwards, as the envelope of
docs/GATEWAY.md §3 (`user_id` and `device_id` already verified by the gateway), and answers with frames.
It never imports `chat_service.gateway`; it has no sockets and no token checks. To the gateway it is a
"chat backend" (docs/GATEWAY.md §3): `async handle(envelope)` and `available()`; `main.py` plugs it in.

Its data is in Cassandra (keyspace `chat`, tables in chat-infra `manual/cassandra-schema.yaml`), reached
only through the generic `CassandraManager` (`core/cassandra_manager.py`, C1 below). Other users are
checked with auth-service's internal user check (ARCHITECTURE.md §5.4). Users' device lists come from
`devices:<user_id>` in Redis db 2, read through chat's own instance of the generic `RedisManager` (the
gateway has another instance of the same class, so neither's failures open the other's), or from
auth-service's internal devices endpoint (§5).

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
| `send` | §4 (fan-out §5) |

The gateway forwards only these types (docs/GATEWAY.md R7.5). Anything else that reaches the module
anyway gets no answer (`[]`).

Every request runs within a time budget (§6).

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
   - `chat_cassandra_unavailable` (0/1): the Cassandra manager has no session yet or is open;
   - the fan-out's metrics: F4.1.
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
history and in the inbox of every other device, §5; ARCHITECTURE.md §5.6). Delivery comes in step 7.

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
3. The `msg_id` lookup (S5): used in this month by another sender → `invalid_request`,
   `"field":"msg_id"`, `msg_id already used in this conversation by another sender`; nothing is written
   and nothing of §5 runs. Then the history row, unless it is a resend (S5): one plain `INSERT` into `message_history`: `conv_id`,
   `month_bucket` (S1.2), `order_id`, `msg_id`, `sender_user_id` = the envelope's `user_id`,
   `sender_device_id` = the envelope's `device_id`, `payload_ver`, `payload` (the decoded bytes),
   `created_at` (the app's time, as a timestamp).
4. Fan-out (§5): an inbox row for every device of every member except the sending device. Then answer
   the `result` with the message's `order_id` (for a resend found by S5: the stored one).
5. Any Cassandra error or timeout in 2 or 3 → `error unavailable`, `storage unavailable` (dev: the cause
   appended, §1); one attempt, no retry (the app keeps the message in its outbox and resends). Nothing
   of §5 runs then.

### S4. Privacy and observability
1. Logged per stored message (after the fan-out): `message stored` with `conv_id`, `msg_id`,
   `order_id`, `devices` (the number of inboxes written) and `duplicate` (`true` for a resend found by
   S5). Never the payload or `created_at`.
2. Metrics: `chat_requests_total{type="send"}` (R4.2); traces as R4.3.
3. Frame size: the gateway's limit after `auth` is 520 KiB (docs/GATEWAY.md R6.2): the largest payload
   (512 KiB of base64 text) + 8 KiB for the other fields (~250 bytes in a send frame).

### S5. The `msg_id` lookup: resends and taken ids (decided 2026-12-31 / 2027-01-01; replaces "no server-side dedup" for this case)
1. Before the history `INSERT`, chat looks the `msg_id` up in this conversation's partition for the
   month of the `order_id` it just made (S1.2): `SELECT order_id, sender_user_id FROM message_history
   WHERE conv_id = ? AND month_bucket = ? AND msg_id = ?`, answered by the SAI index on
   `message_history (msg_id)` inside that one partition.
2. **Any row from another sender** → the send is refused: `error invalid_request`, `"field":"msg_id"`,
   `msg_id already used in this conversation by another sender`. Nothing is written (no history row, no
   device lists read, no inbox rows). Why: apps drop a `msg_id` they already have in the conversation,
   so storing it would give the sender a ✓ for a message nobody sees. `sender_user_id` can't be in the
   `WHERE` (Cassandra would need `ALLOW FILTERING`), so it is checked in code.
3. **Only rows from this sender** (a resend) → nothing is written to the history; the send goes on with
   the stored `order_id` (the oldest, if there are several), the fan-out writes the inboxes again with it
   (the same rows: F3; this finishes a fan-out the first try didn't complete), and the `result` carries
   it. **No row** → a new message: the `INSERT`.
4. Accepted limits (both rules): only the current month is looked at, so a resend in another month (the
   first try in the last moments of a month, the resend in the next) is stored again with a new
   `order_id`, and an id taken in an earlier month isn't noticed; two sends racing each other can both
   pass the lookup (two resends → two rows; two senders → both stored). Apps still drop a known `msg_id`
   in a conversation (PLAN.md §4.2).
5. The lookup is one more Cassandra read per send, in the same partition the `INSERT` writes.
6. A resend whose payload differs from the first (only a broken app) keeps the first payload in
   `message_history`, while the inbox rows are overwritten with the resend's values. Accepted, not
   checked.

## 5. Fan-out (phase 9 step 6)

After the history row (S3.3), `send` writes the message into the inbox of every device of every member of
the conversation **except the sending device**: the `result` proves that device has the message (it sent
it); the sender's other devices do get a row. ✓ (`result`) only after every inbox is written (PLAN.md
§4.3; ARCHITECTURE.md §5.4, §5.6). Delivery (publishing to the holders, `deliver` frames), acks, receipts
and sync are step 7: nothing is published yet.

### F1. Flow
1. Validation, membership check and the history row as before (S2, S3.1–S3.3, S5), in that order.
2. The device list of every member (F2), all members at the same time (`asyncio.gather`). A chat with
   yourself has one member: one list.
3. The devices = the union of the lists, minus the sending device (the envelope's `device_id`). A device
   in two lists is written once. A chat with yourself → only your other devices. No device left (e.g.
   the lists hold only the sending device) → no inbox write, still the `result`.
4. An inbox row for every device (F3), all devices at the same time (`asyncio.gather`), and wait for all
   of them, also when one fails (none is left running after the answer).
5. Every inbox written → the `result`.
6. Failures (dev mode appends the cause after `": "`, §1):
   - any member's device list failed (F2.4) → `error unavailable`, message `device list failed`; no inbox
     is written;
   - an inbox write failed (F3.3, F3.4): Cassandra failing or 10 timeouts → `error unavailable`, message
     `storage unavailable`.
   The history row (and, for an inbox failure, some inboxes) may already be written: the app keeps the
   message in its outbox and resends it; in the same month the resend finds the history row (S5) and
   writes the inboxes again (the same rows).
7. A recipient auth doesn't know (`unknown_user`, a deleted account) has no devices: never a failed send.
   A member with no devices at all gets no row (the history keeps the message for a new device).
8. The whole send runs within its time budget (§6): when it runs out, the send stops (the inbox writes
   and their retries are cancelled) and answers `unavailable` / `deadline exceeded`; the app resends
   (as in 6).

### F2. Device lists (`chat/devices.py`, ARCHITECTURE.md §5.4)
1. `devices:<user_id>` is read with `GETEX devices:<user_id> EX 86400` (the read renews the key's 24 h
   expiry, like auth's write), through chat's own `RedisManager` instance (generic `getex(key, *, ex)`). chat never writes
   or deletes the key (auth owns it).
2. The value must be a JSON array of canonical lowercase UUID strings (8-4-4-4-12); `[]` = no devices.
   Missing, not JSON, not an array, or any entry that isn't such a string → a miss.
3. A miss, chat's `RedisManager` open (then Redis isn't touched at all), or the Redis call failing
   (`RedisManagerError`; the manager counts the failure) → ask auth-service. **Chat has its own
   instance** of the generic `RedisManager` (same class and settings, built in `main.py`): its `GETEX`
   failures never open the gateway's manager (outage mode, docs/GATEWAY.md R8), and the gateway's
   outage never opens chat's. It subscribes to nothing, so its probe is a plain `PING` (every 10 s, every
   3 s while open), which closes it once Redis answers. It starts without waiting for Redis
   (`start_without_waiting`): a Redis away at startup never blocks the pod; device lists then come from
   auth. Then:
   `GET {AUTH_INTERNAL_URL}/internal/users/{user_id}/devices`, header
   `X-Internal-Token: INTERNAL_API_TOKEN`, timeout `AUTH_INTERNAL_TIMEOUT_SECONDS` (2). auth writes the
   Redis key itself on a `200`.
   - `200 {"device_ids":[…]}` (each a canonical UUID string) → that list;
   - `404 {"error":"unknown_user"}` → no devices (not a failure);
   - anything else (`401`, `422`, `429`, `5xx`, a `404` without that error, a `200` without a valid
     `device_ids` list, a timeout, a network error) → the list failed.
4. A failed list is a value (with the reason, e.g. `auth-service answered 429`, `ConnectTimeout`), not an
   exception: the send answers `unavailable` / `device list failed` (F1.6). No retry: the app retries.
5. No copy is kept in memory (PLAN.md open issue: a fallback list in memory, not built).

### F3. The inbox write (`chat/inbox.py`, table `device_inbox`)
The only code that writes `device_inbox` ("one entry point per kind of change"): one function writes one
message into one device's inbox. The inbox holds only the entries the device hasn't acked yet (step 7
deletes acked ones; until then they expire).
1. **The table** (decided 2026-12-31; production schema in chat-infra `manual/cassandra-schema.yaml`,
   a copy in `tests/cql/schema.cql`): `device_inbox`, `PRIMARY KEY ((device_id), conv_id,
   sender_user_id, msg_id, kind)`, plus `order_id`, `sender_device_id`, `payload_ver`, `payload`,
   `created_at`; `default_time_to_live` 30 days, `gc_grace_seconds` 3 h, `LeveledCompactionStrategy`.
   - `kind` is `'message'` (the only one written now) or later `'receipt'`: it is in the key because a
     linked device can hold both a message X and the ✓✓ receipt for X.
   - Why LeveledCompaction: acked entries will be deleted, and a sync reads through the partition's
     tombstones. A local test (insert, then delete ~1 s later) showed TimeWindowCompaction keeping every
     delete tombstone for the whole 30-day TTL, while LCS purged them within about `gc_grace_seconds`.
2. **One plain `INSERT`** per device: `device_id`, `conv_id`, `sender_user_id`, `msg_id`,
   `kind = 'message'`, `order_id`, `sender_device_id`, `payload_ver`, `payload`, `created_at` (the
   history row's values; the table's TTL). No numbers and no conditional writes: writers never wait for
   each other. Why (decided by the owner 2026-12-31): the previous design took a gap-free number per
   device with a conditional batch (LWT); under a flood (50 senders → one phone, +50 ms per Cassandra
   call) 12% of sends failed after 50 lost races: the conditional write serializes the writers and isn't
   fair to them.
3. **Idempotent**: the same message written again is the same key, so the same row. A **timeout**
   (unknown result: the driver's `WriteTimeout` / `ReadTimeout`, its client-side `OperationTimedOut`, or
   the manager's own safety-net timeout, `CassandraCallFailed.timed_out`, C1.2) → the same `INSERT`
   again, at most **10 timeouts** per device and message (`MAX_TIMEOUTS` in `chat/inbox.py`; the tests
   pass their own), all inside the request's time budget (§6). The 10th → the write fails
   (`InboxTimedOut`, `10 timeouts` → `unavailable` / `storage unavailable`, F1.6). Each timeout also
   counts toward the `CassandraManager` breaker (3 failed calls in a row open it, C1.3), so in practice
   the retries usually stop after about 3 with `storage unavailable`; 10 is the upper bound.
4. Any other failure stops at once and fails the write: the manager not available (`CassandraUnavailable`:
   no session, or open), or a call that certainly failed (`NoHostAvailable`, `Unavailable`, an invalid
   query, …).
5. Every call goes through the `CassandraManager`, so a timeout counts as a failed call there: 3 in a row
   open it (C1.3; §7).
6. Tested under load against the local Cassandra (`tests/test_inbox_cassandra.py`, in the normal run):
   50 writers × 20 messages into one device at the same time → every write succeeds, and the device has
   exactly one row per `msg_id` (1000).
7. **`device_sync`** (`device_id` → `synced_at`, TTL 30 days): created with the table, not used yet. In
   step 7 every sync refreshes it; a missing marker = the device's inbox may have expired (resync from
   history).

### F4. Observability
1. Metrics (fixed label values only):
   - `chat_device_lists_total{source}`: `redis`, `auth`, `auth_unknown_user`, `failed`;
   - `chat_inbox_writes_total{outcome}`: one per device and message, `ok`, `failed`, or `cancelled`
     (stopped by the request's time budget, §6; the cancellation is counted and passed on, never
     swallowed);
   - `chat_inbox_timeouts_total`: inserts that timed out (sent again while attempts remain).
2. Traces: auth's devices endpoint is a child span `auth.user_devices`; each inbox insert a
   `cassandra.execute` span; the Redis `GETEX` is traced by the Redis instrumentation.
3. Logs: `device list request failed` with only the status code or the error type; `message stored`
   with the device count and `duplicate` (S4.1). Never payloads or the internal password. Each
   `RedisManager` log line carries `manager` (`gateway` or `chat`), so the two instances can be told
   apart.

## 6. The time budget (decided 2026-12-30)

Chat is treated as a separate service from the gateway, so it can't rely on the gateway cancelling its
work when the gateway stops waiting (that works only inside one process). It stops by itself.
1. The envelope carries `timeout_ms` (docs/GATEWAY.md §3): how long the gateway waits for the answer
   (`HANDLER_TIMEOUT_SECONDS`, 10 s = `10000`). A duration, not a clock time: no clocks are compared
   between the two.
2. Chat starts its own timer when the envelope arrives. Budget = min(`timeout_ms`, **10 s**
   (`MAX_BUDGET`, chat's own cap whatever the gateway sends)) minus a **500 ms margin**
   (`DEADLINE_MARGIN`), so chat's own answer reaches the gateway before the gateway gives up.
3. `timeout_ms` missing, not a JSON integer (`true` / `false`, floats and strings don't count), or ≤ 0:
   the budget is `MAX_BUDGET` (minus the margin).
4. Every request (any type, in `ChatModule.handle`) runs within it. When it runs out, the handler is
   cancelled, with everything it is waiting for (Cassandra calls, auth calls, the inbox writes and their
   retries: nothing is left running), and the answer is `error unavailable` with message
   `deadline exceeded` (dev: `: ran past the deadline` appended), with `ref` and `trace_id` like every
   chat error, counted in `chat_requests_total{outcome="unavailable"}`.
5. No budget at all (`timeout_ms` ≤ the margin): the same answer at once, without any work (dev:
   `: no time left at arrival`).
6. Only chat's own budget gives `deadline exceeded`: a `TimeoutError` raised inside a handler for
   another reason is not turned into it (it goes on up; the gateway logs it and answers `unavailable`).
7. Partial writes before the budget ran out (e.g. the history row and some inboxes) stay, like after any
   other `unavailable`: the app resends; in the same month the resend finds the history row (S5) and
   writes the inboxes again (the same rows).
8. Logged: `chat request deadline exceeded` with the request `type` only.

## 7. Known limits
1. **Cassandra timeouts on inbox writes count toward the Cassandra breaker** (C1.3): a timeout on a
   busy device's partition can't be told apart from a sick Cassandra. The breaker opens only on 3 failed calls in
   a row pod-wide (any success in between resets the count) and closes on the next successful probe
   (every 1 s while open), so a burst of timeouts costs at most a few seconds of `unavailable`.
2. **The `msg_id` lookup covers only the current month and no races** (S5.4): a resend across a month
   boundary, or two racing resends, store the message twice (apps drop the copy by `msg_id`); a `msg_id`
   taken by another sender in an earlier month, or by a racing send, is not refused.
3. **Nothing tells a device it missed messages yet:** the inbox has no numbers. Step 7's sync reads the
   whole (unacked) inbox; `device_sync` tells a device whose inbox may have expired.
4. **Multi-node Cassandra is untested** (one node, replication 1). With replication > 1 the inbox,
   history and membership calls need `LOCAL_QUORUM` (the manager's consistency already, C1.2; with one
   node it is the same as `ONE`), and `gc_grace_seconds` 3 h on `device_inbox` then requires repairs
   more often than every 3 h; otherwise deleted inbox rows can come back (harmless for apps, which drop
   known keys).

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
   `[applied]`); `execute_batch([(cql, params), …])` runs one LOGGED batch and returns its rows too (a
   conditional batch's row has `[applied]` and, when not applied, the current values of the columns in
   its conditions). A failed call raises `CassandraCallFailed` (the driver's error chained); its
   `timed_out` says whether the result is unknown (a `WriteTimeout` / `ReadTimeout`, the driver's
   `OperationTimedOut`, or the manager's safety-net timeout) rather than certainly not applied. Statements are prepared once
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
