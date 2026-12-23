CREATE TABLE durable.runs (
  id           TEXT PRIMARY KEY,
  workflow     TEXT NOT NULL,
  status       TEXT NOT NULL,   -- pending | running | waiting | completed | failed | cancelled
  input        BYTEA NOT NULL,
  output       BYTEA,
  error        TEXT,
  worker       TEXT,
  epoch        BIGINT NOT NULL DEFAULT 0,
  lease_until  TIMESTAMPTZ,
  wake_at      TIMESTAMPTZ,     -- the timer of a waiting run
  wait_signal  TEXT,            -- or the signal it waits for
  code_version TEXT NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL,
  updated_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX runs_claimable ON durable.runs (created_at, id) WHERE status IN ('pending', 'running', 'waiting');
CREATE TABLE durable.journal (
  run_id       TEXT NOT NULL REFERENCES durable.runs(id),
  seq          BIGINT NOT NULL,
  kind         TEXT NOT NULL,   -- step | now | sleep | await | snapshot
  name         TEXT NOT NULL,
  input_hash   BYTEA,
  output       BYTEA,           -- NULL when stored in blobs
  blob_hash    BYTEA,
  error        TEXT,
  epoch        BIGINT NOT NULL,
  completed_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (run_id, seq)
);
CREATE INDEX journal_snapshots ON durable.journal (run_id, seq) WHERE kind = 'snapshot';
CREATE TABLE durable.signals (
  run_id      TEXT NOT NULL REFERENCES durable.runs(id),
  name        TEXT NOT NULL,
  payload     BYTEA,
  received_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (run_id, name)
);
CREATE TABLE durable.blobs (hash BYTEA PRIMARY KEY, data BYTEA NOT NULL);
