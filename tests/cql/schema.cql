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
