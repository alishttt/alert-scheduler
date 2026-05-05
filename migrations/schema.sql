CREATE TABLE IF NOT EXISTS alerts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE,
  schedule TEXT NOT NULL,
  sql TEXT NOT NULL,
  threshold REAL NOT NULL,
  comparator TEXT NOT NULL CHECK (comparator IN ('gt','lt','eq','ne','gte','lte')),
  webhook_url TEXT NOT NULL,
  webhook_template TEXT,
  enabled INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS alert_runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  alert_id INTEGER NOT NULL,
  ran_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  query_value REAL,
  triggered INTEGER NOT NULL,
  webhook_status TEXT,
  error_message TEXT,
  duration_ms INTEGER,
  FOREIGN KEY (alert_id) REFERENCES alerts(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_alert_runs_alert_id_ran_at ON alert_runs(alert_id, ran_at DESC);

PRAGMA foreign_keys = ON;
