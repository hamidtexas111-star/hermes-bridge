CREATE TABLE IF NOT EXISTS jobs (
 id INTEGER PRIMARY KEY,
 prompt TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'queued' CHECK(state IN ('queued','active','sending','done','verify','blocked')),
 attempt INTEGER NOT NULL DEFAULT 0,
 token TEXT,
 until_ts INTEGER NOT NULL DEFAULT 0,
 progress TEXT,
 step INTEGER NOT NULL DEFAULT 0,
 answer TEXT,
 changed INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS work_state ON jobs(state,until_ts,id);

CREATE TABLE IF NOT EXISTS snapshots (
  id TEXT PRIMARY KEY, bytes INTEGER NOT NULL CHECK(bytes BETWEEN 1 AND 50331648),
  created INTEGER NOT NULL DEFAULT (unixepoch()), ready INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS one_staging ON snapshots(ready) WHERE ready=0;
CREATE TABLE IF NOT EXISTS snapshot_parts (
  id TEXT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE,
  part INTEGER NOT NULL, payload BLOB NOT NULL,
  PRIMARY KEY (id,part)
) WITHOUT ROWID;

-- The single runtime node (GitHub Actions job) that currently serves the agent.
CREATE TABLE IF NOT EXISTS nodes (
  id INTEGER PRIMARY KEY CHECK(id=1),
  url TEXT NOT NULL,
  heartbeat INTEGER NOT NULL,
  started INTEGER NOT NULL,
  label TEXT,
  omni_url TEXT
);

-- Small key/value store for watchdog throttles.
CREATE TABLE IF NOT EXISTS control (
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
);

-- Per-IP counter of failed sign-in attempts, used to slow down guessing.
CREATE TABLE IF NOT EXISTS auth_fails (
  ip TEXT PRIMARY KEY,
  minute INTEGER NOT NULL,
  n INTEGER NOT NULL
);
