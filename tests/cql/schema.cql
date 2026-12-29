-- The chat tables chat-service uses today, for the local Cassandra (compose.yaml) and the tests.
-- A COPY: the source of truth is chat-infra manual/cassandra-schema.yaml (docs/CASSANDRA.md there).
-- Its later ALTER TABLE statements are merged into the CREATE TABLEs here. When chat-infra changes a
-- table we use, change it here too. Runs in the current keyspace (cqlsh -k <keyspace>, or the tests'
-- own keyspace); safe to run again.

-- One row per conversation.
CREATE TABLE IF NOT EXISTS conversations (
  conv_id      uuid PRIMARY KEY,
  first_bucket int             -- first history month: reading back stops here
);

-- Chat list: "my conversations".
CREATE TABLE IF NOT EXISTS user_conversations (
  user_id   uuid,
  conv_id   uuid,
  kind      text,              -- 'direct' or 'group'
  title     text,
  joined_at timestamp,
  PRIMARY KEY ((user_id), conv_id)
);

-- Members of a conversation (used to find recipients).
CREATE TABLE IF NOT EXISTS conversation_members (
  conv_id   uuid,
  user_id   uuid,
  role      text,              -- 'member' or 'admin'
  joined_at timestamp,
  PRIMARY KEY ((conv_id), user_id)
);

-- Message history: one partition per conversation and month (the month of order_id, UTC).
CREATE TABLE IF NOT EXISTS message_history (
  conv_id          uuid,
  month_bucket     int,        -- e.g. 202612, the month of order_id (UTC)
  order_id         uuid,       -- UUIDv7, server time
  msg_id           uuid,       -- made by the app
  sender_user_id   uuid,
  sender_device_id uuid,
  payload_ver      int,
  payload          blob,
  created_at       timestamp,  -- the app's clock, for display only
  PRIMARY KEY ((conv_id, month_bucket), order_id)
) WITH CLUSTERING ORDER BY (order_id DESC);

-- Per-device inbox: messages numbered 1, 2, 3, ... (inbox_seq) with no holes. The number and the
-- message are written in one conditional batch (static last_seq + inbox_id), PLAN.md 5.1.
CREATE TABLE IF NOT EXISTS inbox_by_device (
  device_id        uuid,
  inbox_seq        bigint,
  msg_id           uuid,
  conv_id          uuid,
  sender_user_id   uuid,
  sender_device_id uuid,
  payload          blob,          -- ciphertext once E2E exists
  created_at       timestamp,
  last_seq         bigint STATIC, -- the newest number
  inbox_id         uuid STATIC,   -- a new id when the inbox restarts after expiry
  payload_ver      int,
  order_id         uuid,          -- same value as in message_history
  PRIMARY KEY ((device_id), inbox_seq)
) WITH default_time_to_live = 2592000           -- 30 days for devices that stay offline
  AND gc_grace_seconds = 10800                  -- single node, no repairs: short grace is safe
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};
