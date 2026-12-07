export const SCHEMA = `-- SQLite in WAL mode. All timestamps are Unix seconds.
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS workers (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  gpu_name TEXT NOT NULL,
  vram_total_mib INTEGER NOT NULL,
  version TEXT NOT NULL,
  session_hash TEXT,
  state TEXT NOT NULL DEFAULT 'ready',
  free_mib INTEGER,
  used_mib INTEGER,
  external_used_mib INTEGER,
  managed_used_mib INTEGER,
  loaded_models TEXT NOT NULL DEFAULT '[]',
  running_jobs TEXT NOT NULL DEFAULT '[]',
  current_model TEXT,
  burst_count INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL,
  registered_at INTEGER NOT NULL,
  last_seen_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS worker_models (
  worker_id TEXT NOT NULL REFERENCES workers (id) ON DELETE CASCADE,
  model_key TEXT NOT NULL,
  need_mib INTEGER NOT NULL,
  runtime_headroom_mib INTEGER NOT NULL,
  load_sec_est INTEGER NOT NULL,
  policy TEXT NOT NULL,
  PRIMARY KEY (worker_id, model_key)
);

CREATE TABLE IF NOT EXISTS worker_cooldowns (
  worker_id TEXT NOT NULL,
  model_key TEXT NOT NULL,
  until INTEGER NOT NULL,
  PRIMARY KEY (worker_id, model_key)
);

CREATE TABLE IF NOT EXISTS worker_cancels (
  worker_id TEXT NOT NULL,
  job_id TEXT NOT NULL,
  until INTEGER NOT NULL,
  PRIMARY KEY (worker_id, job_id)
);

CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL,
  model_key TEXT NOT NULL,
  priority TEXT NOT NULL,
  kind TEXT NOT NULL,
  timeout_sec INTEGER NOT NULL,
  cost_units INTEGER NOT NULL,
  input TEXT NOT NULL,
  webhook_url TEXT,
  idempotency_key TEXT,
  status TEXT NOT NULL,
  worker_id TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  retry_at INTEGER,
  lease_expires_at INTEGER,
  deadline_at INTEGER,
  cancel_requested INTEGER NOT NULL DEFAULT 0,
  cancel_requested_at INTEGER,
  progress_stage TEXT,
  progress REAL NOT NULL DEFAULT 0,
  step INTEGER,
  total_steps INTEGER,
  eta_sec INTEGER,
  message TEXT,
  error_code TEXT,
  error_message TEXT,
  error_retryable INTEGER,
  scheduled_attempts INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL,
  assigned_at INTEGER,
  started_at INTEGER,
  finished_at INTEGER,
  metrics TEXT,
  UNIQUE (user_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS jobs_status_created ON jobs (status, created_at);
CREATE INDEX IF NOT EXISTS jobs_user_status ON jobs (user_id, status);
CREATE INDEX IF NOT EXISTS jobs_worker_status ON jobs (worker_id, status);

CREATE TABLE IF NOT EXISTS job_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  type TEXT NOT NULL,
  data TEXT NOT NULL,
  created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS job_events_job ON job_events (job_id, id);

CREATE TABLE IF NOT EXISTS artifacts (
  job_id TEXT NOT NULL,
  name TEXT NOT NULL,
  mime TEXT NOT NULL,
  bytes INTEGER NOT NULL,
  sha256 TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (job_id, name)
);

CREATE TABLE IF NOT EXISTS failures (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  model_key TEXT NOT NULL,
  code TEXT NOT NULL,
  message TEXT NOT NULL,
  at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS failures_at ON failures (at);

CREATE TABLE IF NOT EXISTS user_stats (
  user_id TEXT PRIMARY KEY,
  last_dispatched_at INTEGER
);

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
`
