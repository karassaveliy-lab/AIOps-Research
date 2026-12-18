CREATE TABLE IF NOT EXISTS aiops_state (
  id integer PRIMARY KEY CHECK (id = 1), revision bigint NOT NULL, payload jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS topology_snapshot (
  revision bigint PRIMARY KEY, payload jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS observation (
  cluster_id text NOT NULL, event_id text NOT NULL, event_time timestamptz NOT NULL,
  node_id text NOT NULL, metric text NOT NULL, payload jsonb NOT NULL,
  PRIMARY KEY (cluster_id, event_id)
);
CREATE INDEX IF NOT EXISTS observation_node_time ON observation(cluster_id, node_id, event_time);
CREATE TABLE IF NOT EXISTS incident (
  id text PRIMARY KEY, revision bigint NOT NULL, status text NOT NULL, payload jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_log (
  id bigserial PRIMARY KEY, recorded_at timestamptz NOT NULL, action text NOT NULL,
  subject text NOT NULL, detail text NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
  id text PRIMARY KEY, acknowledged boolean NOT NULL, payload jsonb NOT NULL
);
