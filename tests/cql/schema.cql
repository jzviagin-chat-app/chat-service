-- The chat tables chat-service uses today, for the local Cassandra (compose.yaml) and the tests.
-- A COPY: the source of truth is chat-infra manual/cassandra-schema.yaml (docs/CASSANDRA.md there).
-- Its later ALTER TABLE statements are merged into the CREATE TABLEs here. When chat-infra changes a
-- table we use, change it here too. Runs in the current keyspace (cqlsh -k <keyspace>, or the tests'
-- own keyspace); safe to run again.

-- Last history number handed out per conversation; first_bucket = the first history month (YYYYMM).
CREATE TABLE IF NOT EXISTS conversation_seq (
  conv_id      uuid PRIMARY KEY,
  last_seq     bigint,
  first_bucket int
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
