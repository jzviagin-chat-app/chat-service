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

-- Finds a resent message in its month (send's same-month dedup, docs/CHAT.md S5). The query names
-- the whole partition (conv_id, month_bucket) plus msg_id, so the index is read in one partition.
CREATE INDEX IF NOT EXISTS message_history_msg_id ON message_history (msg_id) USING 'sai';

-- Replaced by device_inbox (step 6 was never deployed with it; empty in production).
DROP TABLE IF EXISTS inbox_by_device;

-- Per-device inbox: the entries a device hasn't acked yet. One plain INSERT per entry; the key makes
-- a repeated write the same row. kind is in the key: a linked device can later hold both a message
-- and the read receipt for it ('message' | 'receipt'; only 'message' is written so far).
-- LeveledCompaction: acked entries will be deleted (step 7), and LCS purges those tombstones soon
-- after gc_grace, while TWCS would keep them for the whole 30-day TTL (docs/CHAT.md F3).
CREATE TABLE IF NOT EXISTS device_inbox (
  device_id        uuid,
  conv_id          uuid,
  sender_user_id   uuid,
  msg_id           uuid,
  kind             text,
  order_id         uuid,          -- same value as in message_history
  sender_device_id uuid,
  payload_ver      int,
  payload          blob,          -- ciphertext once E2E exists
  created_at       timestamp,
  PRIMARY KEY ((device_id), conv_id, sender_user_id, msg_id, kind)
) WITH default_time_to_live = 2592000           -- 30 days for devices that stay offline
  AND gc_grace_seconds = 10800                  -- single node, no repairs: short grace is safe
  AND compaction = {'class': 'LeveledCompactionStrategy'};

-- When a device last synced: refreshed by every sync (step 7); missing = its inbox may have expired.
-- Not used by the code yet.
CREATE TABLE IF NOT EXISTS device_sync (
  device_id uuid PRIMARY KEY,
  synced_at timestamp
) WITH default_time_to_live = 2592000;
