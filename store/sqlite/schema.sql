-- Times are Unix microseconds, so that comparing them never depends on how a
-- driver formats a timestamp.
CREATE TABLE runs (
  id           TEXT PRIMARY KEY,
  workflow     TEXT NOT NULL,
  status       TEXT NOT NULL,   -- pending | running | waiting | completed | failed | cancelled
  input        BLOB NOT NULL,
  output       BLOB,
  error        TEXT,
  worker       TEXT,
  epoch        INTEGER NOT NULL DEFAULT 0,
  lease_until  INTEGER,
  wake_at      INTEGER,         -- the timer of a waiting run
  wait_signal  TEXT,            -- or the signal it waits for
  code_version TEXT NOT NULL,
  created_at   INTEGER NOT NULL,
  updated_at   INTEGER NOT NULL
);
CREATE INDEX runs_claimable ON runs (created_at, id) WHERE status IN ('pending', 'running', 'waiting');
CREATE TABLE journal (
  run_id       TEXT NOT NULL REFERENCES runs(id),
  seq          INTEGER NOT NULL,
  kind         TEXT NOT NULL,   -- step | now | sleep | await | snapshot
  name         TEXT NOT NULL,
  input_hash   BLOB,
  output       BLOB,            -- NULL when stored in blobs
  blob_hash    BLOB,
  error        TEXT,
  epoch        INTEGER NOT NULL,
  completed_at INTEGER NOT NULL,
  PRIMARY KEY (run_id, seq)
);
CREATE INDEX journal_snapshots ON journal (run_id, seq) WHERE kind = 'snapshot';
CREATE TABLE signals (
  run_id      TEXT NOT NULL REFERENCES runs(id),
  name        TEXT NOT NULL,
  payload     BLOB,
  received_at INTEGER NOT NULL,
  PRIMARY KEY (run_id, name)
);
CREATE TABLE blobs (hash BLOB PRIMARY KEY, data BLOB NOT NULL);
