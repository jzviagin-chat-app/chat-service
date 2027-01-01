# Gateway: requirements and schema

The gateway is chat-service's socket layer (PLAN.md §4.1 in chat-infra): it holds the devices'
WebSockets, checks their tokens, keeps the registry in Redis, forwards each device's frames to the chat
module one at a time and closes sockets when told to. It has no chat logic.

This file is the **written schema** between the gateway, the app, the chat module and auth-service:
the frames on the socket, the close codes, the envelope passed to chat and the messages on Redis.
`gateway/` and `chat/` never import each other; they exchange plain JSON-shaped dicts described here.
The contracts it implements are ARCHITECTURE.md §5.1–5.3 (chat-infra).

Every timer and limit below is a setting (env var in brackets, default after it): see
`src/chat_service/config.py`.

---

## 1. Frames on the socket

Text frames, one JSON object each, with a string `type`. Unknown fields are ignored everywhere.
A frame may carry `ref` (any JSON value, chosen by the app) to match an answer to it, and
`traceparent` (W3C, optional) to continue the app's trace.

### App → gateway
| Frame | Meaning |
|---|---|
| `{"type":"auth","token":"<access token>","protocol":1}` | First frame (within 5 s), and again before the token expires (renewal) |
| `{"type":"ping"}` | Answered with `{"type":"pong"}` |
| `{"type":"send",...}`, `{"type":"create_conversation",...}` | Requests, forwarded to chat (R7, §3; docs/CHAT.md) |
| any other type | With a `ref`: `error unknown_type`; without: ignored (R7.5) |

### Gateway → app
| Frame | Meaning |
|---|---|
| `{"type":"auth_ok","exp":<unix seconds>}` | Token accepted (connect or renewal); `exp` is the token's |
| `{"type":"auth_required"}` | The token expired (or is too old during a Redis outage, R8). The app must renew whenever it gets this: a fresh `auth` within 30 s, else 4003. The end of outage mode doesn't cancel it (intended) |
| `{"type":"signed_out"}` | The device is signed out; the socket closes with 4004 |
| `{"type":"upgrade_required","min_protocol":1}` | Unsupported `protocol`; closes with 4005 |
| `{"type":"resync"}` | Live pushes may have been missed (after a Redis outage): sync from the cursor |
| `{"type":"pong"}` | Answer to `ping` |
| `{"type":"error","error":"<code>","message":"<text>"[,"ref":...][,"trace_id":...]}` | See the codes below |
| frames from chat | Whatever the chat module answers (§3): `result` / `error` with the request's `ref` (docs/CHAT.md §1) |

Gateway error codes: `auth_timeout`, `invalid_token`, `token_expired`, `unavailable`, `replaced`,
`rate_limited`, `frame_too_large`, `bad_frame`, `unknown_type`. Every error frame carries a short
`message` (debug text, one fixed text per code, `protocol.MESSAGES`; decided 2026-12-23): apps branch on
`error`, never on `message`. `ref` is added only to `unavailable` and `unknown_type` answers for a
frame that had one. The chat module's own codes are in docs/CHAT.md.

Error details (decided 2026-12-24):
- With `ENVIRONMENT=dev` the message carries the exact cause after `": "` where the gateway knows one:
  a token refused (the verification error's type, e.g. `the token is not valid: InvalidSignatureError`),
  the chat backend timing out (`chat backend timed out`) or raising (its error type). In prod (the
  default) only the fixed text. Never tokens or frame contents.
- `trace_id` (32 lowercase hex): the trace id of the frame being answered (its span, R10.2; with tracing
  off, the app's own `traceparent` when it sent one). Present on errors sent while handling a parsed
  frame (token errors, `unknown_type`, `unavailable` from the backend);
  left out when there is none: refusals before the frame is parsed (`rate_limited`, `frame_too_large`,
  `bad_frame`), `auth_timeout`, and closes from timers and background loops (`token_expired`
  after the renewal grace, `replaced`, chat down).

### Close codes
| Code | Why | Frame sent before |
|---|---|---|
| 1012 | The pod is shutting down | none |
| 1009 | A message above `MAX_FRAME_BYTES` + 1 KiB: uvicorn refuses it before reading it into memory (R6.2) | none |
| 1013 | JWKS unreachable and no usable cached key; or too many unauthenticated sockets on this pod; or chat unavailable for `CHAT_UNAVAILABLE_GRACE_SECONDS` (R7.6) | `error unavailable` (JWKS and chat only) |
| 4001 | No `auth` within 5 s | `error auth_timeout` |
| 4002 | Bad or unknown token; renewal for another device | `error invalid_token` |
| 4003 | Token expired (at connect, or no renewal within the grace) | `error token_expired` |
| 4004 | Device signed out | `signed_out` |
| 4005 | Unsupported protocol | `upgrade_required` |
| 4006 | The device connected again (on this pod or another) | `error replaced` |
| 4007 | 10 rate-limit refusals in a row | `error rate_limited` (the last refusal) |

---

## 2. Requirements

### R1. Connect and auth
1. The socket is accepted. While chat is down (R7.6) it is closed at once with `error unavailable` and
   1013. If this pod already has `MAX_UNAUTHENTICATED` (1000) sockets that have not authenticated yet,
   the new one is closed at once with 1013.
2. The app must send an `auth` frame within `AUTH_TIMEOUT_SECONDS` (5). Otherwise: `error auth_timeout`,
   close 4001.
3. Before auth, frames of any other type are ignored (the timer keeps running). Limits (R6) apply.
4. Supported protocols: {1}. An `auth` frame whose `protocol` is missing or another value:
   `upgrade_required`, close 4005. (Checked before the token.)
5. Token check (same rules as auth-service): header `alg` must be `EdDSA`; key chosen by the header's
   `kid` from the JWKS at `JWKS_URL`; `iss` = `JWT_ISSUER` (`auth-service`); claims `sub`, `did`, `iat`,
   `exp`, `jti` required; `sub` and `did` must be UUIDs; leeway `TOKEN_LEEWAY_SECONDS` (30).
6. JWKS cache: keys are kept `JWKS_CACHE_SECONDS` (300). An unknown `kid` refetches, and a stale cache
   is refreshed, but a fetch is attempted at most once every `JWKS_REFETCH_MIN_SECONDS` (30) per pod.
   If a fetch fails, a key already in the (stale) cache is still used.
7. Failures: bad or unknown token → `error invalid_token`, close 4002; expired → `error token_expired`,
   close 4003; JWKS unreachable and the `kid` not in the cache → `error unavailable`, close 1013.
8. Then, in this order (ARCHITECTURE §5.1): write `conn:<did>` = gateway id with `EX CONN_TTL_SECONDS`
   (90); the revoked check (R4). If revoked: `signed_out`, close 4004, and `conn:<did>` is
   removed with a compare-and-delete.
9. Otherwise `auth_ok` with the token's `exp`.
10. If this pod already holds a socket for the same device, the old one gets `error replaced` and close
    4006 (the new socket keeps `conn:<did>`).

### R2. Registry and holder channel (Redis db 2, `SHARED_REDIS_URL`)
1. Gateway id = `POD_NAME` (the hostname outside Kubernetes).
2. Heartbeat every `HEARTBEAT_INTERVAL_SECONDS` (10) for every authenticated socket, one atomic Lua script
   per key (pipelined): key missing → `SET conn:<did> <id> EX 90`; key is ours → `EXPIRE 90`; key
   belongs to another gateway → the device connected elsewhere: close this socket with
   `error replaced`, 4006.
3. When any socket closes: compare-and-delete `conn:<did>` (delete only if the value is still ours, and
   only if this socket is still the pod's current socket for the device).
4. The gateway subscribes to `gateway:<gateway_id>`. Messages: see §4. `close_device` for a device we
   hold → `signed_out`, close 4004; for one we don't hold → ignored. Other types and malformed messages
   are ignored (logged at debug). The subscription is held by the RedisManager (R8), which reconnects on
   its own; the gateway's listener is a plain function that hands work to a task and never waits.
5. **The background loops never wait on a phone.** What the heartbeat (`resync`, closing a replaced
   socket), the per-minute revoked sweep (`signed_out`) and the holder channel (`close_device`) send to
   a socket runs in a task of its own, one per socket, with its steps in order (e.g. `signed_out`, then
   close 4004); the loop doesn't wait for it. A task not finished within
   `BACKGROUND_SEND_TIMEOUT_SECONDS` (5) means the phone stopped reading: the gateway gives up on the
   socket (no close frame can get through). The connection itself goes away when uvicorn's keepalive
   ping drops it, within about 40 s, or when the phone reads again; until then the socket stays
   registered. Accepted (owner, 2026-12-17): a stuck phone can't send or receive anyway, and its
   messages wait in its inbox. It is counted with the code of a close already under way, else 1013. The gateway keeps a reference to
   each task, logs its errors (type and location only), and cancels the ones still running on shutdown,
   before the 1012 closes. The device's own frames (replies, R7) are still sent in order and awaited:
   that is the one-frame-at-a-time rule.
6. Sends need no lock: uvicorn (`websockets-sansio`) writes each frame whole in one `transport.write`,
   so frames from two tasks can't interleave. A send or close on a socket that is already closed or
   gone is logged at debug, never raised.

### R3. Token renewal and expiry
1. An `auth` frame on an open socket is verified as in R1.4–R1.7, except that failures always close
   with the R1.7 codes; its `did` must equal the socket's device, else `error invalid_token`, 4002. Then
   the revoked check (4004 if revoked). Then the socket's `exp` and `iat` are replaced and `auth_ok` sent.
2. When the token expires (`exp` + leeway): `auth_required`. From then on nothing is forwarded (each
   forwardable frame gets `auth_required` again), `ping` is still answered, and without a valid `auth`
   within `RENEWAL_GRACE_SECONDS` (30): `error token_expired`, close 4003.
3. Every frame also checks the expiry first (a timer can fire late).
4. During a Redis outage (R8.3), a renewal whose token `iat` is already older than
   `OUTAGE_TOKEN_MAX_AGE` is not accepted: it gets `auth_required` (not `auth_ok`), the socket keeps its
   old token, and the grace timer keeps running (it is started if it wasn't). Otherwise an app renewing
   with its old token would loop between `auth_ok` and `auth_required`. Valid fresh tokens are
   accepted as in R3.1.

### R4. Revoked checks (`revoked:device:<did>` exists = signed out; decided 2026-12-18)
A check asks the pod's **local revoked list** first (a hit needs no Redis call, and works while Redis
is unavailable or after it lost its data), then Redis: `GET revoked:device:<did>`. Same retry and
accept rules as R8.2: a device's check retries once; both attempts failing, or Redis unavailable →
accepted, unless the local list knows the device.
1. On connect and on every new token (R1.8, R3.1).
2. On every frame from an authenticated device, after the rate limit (a flood never reaches Redis).
   An `auth` frame is checked by the renewal itself, after its token (R3.1).
3. Every `REVOKED_CHECK_INTERVAL_SECONDS` (60) for all the pod's sockets: the local list, then ONE
   `MGET` for the others (no retry).
4. A hit: `signed_out`, close 4004.
5. **The local revoked list** (in memory, per pod): device id → expiry, `REVOKED_TTL` (1020 s, the
   lifetime of auth's keys) after the pod FIRST saw it; later sightings don't extend it (first seen ≥
   the revocation, so the entry never expires before auth's key). Filled from:
   - every check above that found the key in Redis;
   - every `close_device` push, also for a device this pod doesn't hold;
   - a full `SCAN MATCH revoked:device:* COUNT 1000`: once at startup, after Redis is reachable and
     before any socket is accepted (retried like the first Redis contact, R9.1), then every
     `REVOKED_SCAN_INTERVAL_SECONDS` (300; must be below 1020, checked at startup). Each round first
     drops the expired entries. The scan is skipped while the RedisManager is open; it awaits Redis
     batch by batch (the event loop runs in between); one that fails midway keeps what it found and
     counts as one failure.

   A device that a push or the scan adds to the list and that is connected to this pod is signed
   out at once (R4.4; counted as `push` / `scan`), not at the next minute sweep. Only a device new to
   the list, and not a socket already closing: one a check found is closed by that check (counted
   once). The minute sweep (3.) stays: it catches a lost push within ~1 min.

### R5. Keepalive
1. The app's `{"type":"ping"}` is answered with `{"type":"pong"}` (also while `auth_required`).
2. WebSocket-level ping/pong is done by uvicorn, not by the gateway: see §6.

### R6. Limits (per socket, in memory)
1. Token bucket: `RATE_LIMIT_PER_SECOND` (20) frames/s, burst `RATE_LIMIT_BURST` (40). Every frame
   received counts (auth and ping too, before auth too). Over it: `error rate_limited`, frame dropped.
   `RATE_LIMIT_MAX_REFUSALS` (10) refusals in a row: close 4007. An accepted frame resets the count.
2. Frame size (UTF-8 bytes): at most `MAX_FRAME_BYTES_UNAUTHENTICATED` (16 KiB) before auth,
   `MAX_FRAME_BYTES` (520 KiB) after: a `send` with the largest payload (512 KiB of base64 text,
   docs/CHAT.md §4) plus 8 KiB for its other fields fits. Bigger: `error frame_too_large`, frame dropped.
   Memory guard: uvicorn reads a whole message before the app sees it, so it runs with
   `ws_max_size` = `MAX_FRAME_BYTES` + 1 KiB (`src/chat_service/server.py`, used by the container, local
   runs and the tests). A bigger message (before or after auth) is refused by uvicorn without buffering
   it: close 1009, no error frame. Between the two limits the gateway's own `frame_too_large` answers.
   uvicorn's WebSocket implementation is pinned to `websockets-sansio`, which stops reading a socket after
   each message until the app takes it: with one frame at a time, at most one message per socket waits
   in memory (the rest stays in the kernel's TCP buffers). `ws_max_queue` = 1 (it only applies to the
   older `websockets` implementation; set so a switch can't allow 32 queued messages again).
3. Binary frames, invalid JSON, a JSON value that isn't an object, or no string `type`:
   `error bad_frame`, frame dropped; the socket stays open.
4. Checks run in this order: rate limit, size, JSON, then expiry, revoked, type (`auth`, `ping`, then
   an unknown type, R7.5), then the token rules (`auth_required`, outage age, R3, R8).

### R7. Forwarding to chat
1. Every frame of a chat type (5.) that passes the checks is passed to the chat backend that `main.py`
   gave the gateway (`handle`, §3), as the envelope of §3. It returns a list of frames, sent back in
   order.
2. One frame at a time per device: the next frame is not read until the backend answered.
3. Backend timeout `HANDLER_TIMEOUT_SECONDS` (10), or it raises: `error unavailable` (+ `ref`).
   The envelope carries this timeout as `timeout_ms` (§3), so chat stops by itself before it; the
   gateway's own timeout stays as the safety net.
   A raised error is logged with its type and the traceback's file:line locations only, never its
   message or variables (they could quote the frame).
   The socket stays open.
4. Health (decided 2026-12-23): `/livez` (liveness and startup probes) always answers 200 once the
   app has started (the app answers nothing before startup is done, R9.1); it never depends on chat,
   Redis or Cassandra. `/healthz` (readiness only) answers 200 when startup is done and chat is
   available (`available()`, §3), else 503, at once (also during a blip shorter than 6.).
5. **Requests** (ARCHITECTURE.md §5.6): the gateway keeps the set of frame types it forwards to chat:
   `send`, `create_conversation`. A frame of any other type (not `auth` or `ping`) is not forwarded:
   with a `ref` it gets `{"type":"error","ref":…,"error":"unknown_type","message":"unknown frame type"}`,
   without one it is ignored (no answer). Both are counted as refused (`unknown_type`). This check comes
   before the token rules (an unknown type never needs a token: no `auth_required` for it). Adding a type
   here is how a new chat operation is opened to the app.
6. **Chat down (decided 2026-12-23).** The gateway checks the backend's `available()` every
   `CHAT_CHECK_INTERVAL_SECONDS` (1). Chat unavailable for `CHAT_UNAVAILABLE_GRACE_SECONDS` (10) in a row
   = **chat down**: every socket of the pod (authenticated or not) gets `error unavailable` and close
   1013 (sent in tasks of their own, R2.5), and new sockets are refused right after they are accepted,
   before `auth`, the same way (the clearest point: nothing is verified or registered for a socket that
   can't be served; the app reconnects later, and the readiness probe has already sent new connections
   to other pods). Chat available again (one check): chat down ends, sockets are accepted again. A
   shorter blip closes nothing: requests get `unavailable` from the backend meanwhile. Logged once per
   transition (`chat down`, with `closed_sockets`; `chat up`); metrics R10.1. Independent of Redis
   outage mode (R8), which is unchanged. Why: a socket that can't send or create anything is useless;
   closed, the app reconnects to a pod (or a moment) where chat works.

### R8. Redis outage mode (decided 2026-12-16; refactored and marker rule changed 2026-12-18)
Every gateway Redis call goes through its `RedisManager` (`core/redis_manager.py`; the chat module has
its own instance of the same class, docs/CHAT.md F2.3, so chat's failures never start outage mode;
each instance's log lines carry its `name` as `manager`: `gateway` or `chat`): generic infrastructure that
owns the client, an open/closed state ("is Redis reachable"), the pub/sub connection and a probe, and
knows nothing about devices or keys. The gateway (`gateway/hub.py`) decides **outage mode starts when
the manager opens** (and only then).
1. **The manager opens** on the first of:
   - `connection`: the pub/sub connection breaks (opens at once);
   - `failures`: `BREAKER_FAILURE_THRESHOLD` (3) consecutive Redis calls fail; a success resets the count;
   - `probe_lost`: the probe it published on `gateway:<id>` never arrived (item 5): the connection is
     dead, sign-out pushes may have been missed.

   The marker `revoked:synced` is not used any more (owner, 2026-12-18; auth-service stops writing
   it): after a Redis data loss the local revoked list (R4.5) still knows every device the pod saw.
   Not in it: a device signed out on another pod after this pod's last scan (≤ 5 min); it is caught
   once auth-service's per-minute resync has rewritten the revoked keys (auth must keep that resync).
2. **Timeouts and retry:** each Redis call has a `REDIS_TIMEOUT_SECONDS` (0.5) timeout (redis-py's own
   retries are off). Checks made for a device (the revoked check on connect, renewal and each frame)
   retry once; if both attempts fail the check accepts (§5.1); both attempts count toward the 3.
   Background loops (heartbeat, per-minute sweep) don't retry; a failure counts once. Writes for a
   device (`conn:` on connect, the compare-and-delete on close) are tried once: the heartbeat rewrites
   `conn:`, and a stale one expires within 90 s.
3. **While the manager is open,** calls are skipped (they fail at once, no timeout wait). **In outage
   mode** new sockets are accepted (their `conn:` is written by the heartbeat); revoked checks answer
   from the local revoked list only, and accept a device it doesn't know. A frame to forward whose token `iat` is older than
   `OUTAGE_TOKEN_MAX_AGE` (120 s) is not forwarded: `auth_required` and the R3.2 grace timer (an honest
   app renews through auth-service, which needs only Postgres; a revoked device can't); a renewal with
   such a token gets `auth_required` too (R3.4). The gateway's heartbeat runs every
   `OUTAGE_HEARTBEAT_INTERVAL_SECONDS` (3) instead of 10 s. A pending `auth_required` stays pending after
   outage mode ends: the app must still renew (intended).
4. **The manager closes only by itself,** in a probe round, when all of these hold: subscribed (Redis
   confirmed the `SUBSCRIBE`), the round's own probe received (waiting up to `REDIS_TIMEOUT_SECONDS`) and
   its `PUBLISH` succeeded. A round that opened it (a lost probe) doesn't close it: a later one does.
   **Outage mode ends** when the manager is closed and a heartbeat round rewrote every socket's `conn:`
   (when the manager closes, the gateway runs that round at once). Then
   `{"type":"resync"}` goes to every connected device, once per outage, and the heartbeat stays at 3 s for
   `RECOVERY_FAST_HEARTBEAT_SECONDS` (30) more, then goes back to 10 s; if outage mode starts again
   meanwhile, that window is cancelled. Why: a socket that connected while Redis was unavailable, after
   the ending round's snapshot, skipped its own `conn:` write; the next 3 s round writes it.
5. **The probe checks the pub/sub connection end to end.** The manager publishes
   `{"type":"probe","id":"<new random id>"}` on our own channel every `HEARTBEAT_INTERVAL_SECONDS` (10),
   every 3 s while open and for 30 s after closing (switching to 3 s at once when it opens). Probes are
   internal: never passed to listeners. At the start of the next round, if that probe hasn't arrived (it
   gets up to `REDIS_TIMEOUT_SECONDS` more; normally it takes milliseconds), the manager drops the
   connection, subscribes on a new one, and opens (`probe_lost`). Why not `PUBSUB NUMSUB`: it only
   reports what Redis believes; a connection that a firewall or NAT dropped silently still counts there
   while pushes vanish. One lost probe is enough: TCP loses nothing on a healthy connection.
   - Subscribed means Redis's confirmation of the `SUBSCRIBE` arrived (sending the command isn't
     enough). A probe is expected back only if it was published on a confirmed subscription, and counts
     as lost only if the connection is still on that same subscription (one that already failed and
     reconnected is left alone).
   - With the 10 s interval, a connection that died silently is found within about 20 s.
   - A failed `PUBLISH` counts as a normal failure; there is then no probe to check in the next round.
   - A failed heartbeat (the gateway's `conn:` batch) only counts toward the 3 failures.
6. **The manager never stops silently:** a pub/sub Redis error is logged and opens it (`connection`);
   the broken connection is closed at once and a new one subscribes: the first attempt immediately, then
   every `OUTAGE_HEARTBEAT_INTERVAL_SECONDS` (3) while it keeps failing. redis-py's own automatic
   re-subscribe is turned off: it re-subscribed the broken connection before reporting the error, so
   Redis counted a subscriber that nobody read and sign-out pushes to it were lost. Any other error in its loops is
   logged (type and location only, never a message) and the loop goes on after a 1 s pause, so a
   repeating error can't spin. A listener that raises is logged the same way and skipped; the message is
   never logged.

### R9. Startup and shutdown
1. Startup retries the first Redis connection (`PING`) for up to `REDIS_STARTUP_TIMEOUT_SECONDS` (60),
   then fails (the pod exits and Kubernetes restarts it). Then the first revoked scan (R4.5), retried
   the same way for up to another `REDIS_STARTUP_TIMEOUT_SECONDS`; sockets are accepted only after it.
2. Shutdown: every socket closed with 1012, their `conn:` keys compare-and-deleted, then the
   RedisManager unsubscribes and closes its client. (uvicorn also closes open WebSockets with 1012 when it stops.)

### R10. Observability
1. Prometheus metrics on a separate port, `METRICS_PORT` (9100), at any path (`/metrics` by
   convention), in the same process. Not on 8000: the ingress routes `/` to port 8000, so anything there
   is public; 9100 isn't routed. Metrics: `gateway_open_sockets`, `gateway_unauthenticated_sockets` (gauges),
   `gateway_closes_total{code}` (codes we close with; `client` when the app closed),
   `gateway_revoked_hits_total{source}` (`connect`, `renewal`, `frame`, `minute`, `push`, `scan`; `cache` when
   the local revoked list answered), `gateway_revoked_cached` (gauge: entries in the local list),
   `gateway_revoked_scan_seconds` (histogram: duration of completed revoked scans),
   `gateway_refused_frames_total{reason}` (`rate_limited`, `frame_too_large`, `bad_frame`,
   `auth_required`, `unknown_type`), `gateway_redis_outage` (0/1: outage mode, R8),
   `gateway_breaker_openings_total{trigger}` (outage mode starts, by the RedisManager's reason:
   `connection`, `failures`, `probe_lost`; only the first of an outage counts),
   `gateway_jwks_fetches_total{outcome}` (`ok`,
   `error`), `gateway_chat_down` (0/1: R7.6), `gateway_chat_downs_total` (chat-down starts; the closed
   sockets are counted in `gateway_closes_total{code="1013"}`). Labels hold fixed values only.
2. Tracing (only with `OTEL_EXPORTER_OTLP_ENDPOINT`): one span per parsed frame, named after its type
   (`frame` when the type isn't a short lowercase name), child of the frame's `traceparent` when that is
   valid W3C; the checks, Redis calls and the handler call run inside it, and the envelope carries the
   span's `traceparent`. One span per holder-channel message, continuing its `traceparent`. Redis
   commands get spans (the Redis instrumentation).
3. JSON logs (PR 1 format, plus `trace_id`/`span_id` inside a span): connects and closes with
   `device_id`, close `code` and `reason`. Never tokens or frame contents.

---

## 3. Gateway → chat: the chat backend and the envelope

The gateway treats chat as a separate service already (decided 2026-12-23): it talks to it only
through a **chat backend** (`gateway/backend.py`, `ChatBackend`):
- `async handle(envelope) -> list[frame]`: one forwarded frame (below);
- `available() -> bool`: can chat serve requests right now (a plain read, called every second; R7.4,
  R7.6).

`main.py` plugs in the in-pod chat module (its `available()`: the Cassandra manager is connected and
not open, docs/CHAT.md §3). Later the backend becomes a network client to a separate chat service;
the gateway code doesn't change then.

The gateway calls `handle` with one dict per forwarded frame and awaits a list of frames:
```json
{"user_id": "<sub>", "device_id": "<did>", "traceparent": "00-…-…-01", "timeout_ms": 10000, "frame": {"type": "send", "ref": 7, "...": "..."}}
```
- `frame` is the app's frame as received (unknown fields included).
- `traceparent` is present when known (the frame's span, or the app's own when tracing is off).
- `timeout_ms` (always present, decided 2026-12-30): how long the gateway waits for the answer, an
  integer in milliseconds (`HANDLER_TIMEOUT_SECONDS` × 1000). A duration, not a clock time, so the two
  sides never compare clocks. Chat starts its own timer on arrival and stops its work by itself before
  it runs out (docs/CHAT.md §6): chat is treated as a separate service, so it can't rely on the gateway
  cancelling its work (that works only inside one process). When it runs out the gateway answers
  `unavailable` itself (R7.3).
- The answer is a list of frames (dicts) to send to this socket, in order; `[]` = nothing to send.

- `frame.type` is one of the chat types of R7.5.

What the chat module answers: docs/CHAT.md.

## 4. Redis (db 2, shared with auth-service)

| Key / channel | Value | Written by |
|---|---|---|
| `conn:<device_id>` | the holder's gateway id, `EX 90`, refreshed every 10 s | the gateway |
| `revoked:device:<device_id>` | `"1"`, 17 min; exists = signed out (GET, MGET, SCAN; kept in the local revoked list, R4) | auth-service (read only here) |
| channel `gateway:<gateway_id>` | messages below, compact JSON | auth-service (later chat); probes: the gateway itself |

`revoked:synced` is no longer read by the gateway (2026-12-18).

Channel messages:
- `{"type":"close_device","device_id":"<id>"[,"traceparent":"…"]}`: sign the device out (from auth).
- `{"type":"deliver",...}`: later (step 5); ignored for now.
- `{"type":"probe","id":"<random id>"}`: published by this pod's RedisManager, to itself (R8.5).
  Internal: no other service sends it.

## 5. Out of scope for now
- `deliver` messages and the sync protocol (step 7), messages (steps 5–6).
- Presence and typing events.

## 6. Keepalive (decided 2026-12-16)
- ASGI (the interface between uvicorn and FastAPI) has no ping/pong messages: the app can neither send a
  WebSocket ping nor see a pong. So the protocol-level keepalive is uvicorn's own, with its defaults: it
  pings every open socket every 20 s (`--ws-ping-interval`) and drops a socket whose pong doesn't come
  within 20 s (`--ws-ping-timeout`). The Dockerfile sets neither flag.
- A socket dropped that way (or by the network, without a close frame) reaches the gateway as a normal
  disconnect: the usual cleanup runs, including the compare-and-delete of `conn:<device_id>`, and the close
  is counted as `client`.
- The app's own `{"type":"ping"}` → `{"type":"pong"}` stays (R5.1): the app can use it to check the path
  end to end.
