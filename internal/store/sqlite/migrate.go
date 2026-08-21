package sqlite

import (
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3"
)

// schemaMigrations tracks applied migrations.
const createMigrationsTable = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);`

var migrations = []string{
	`
CREATE TABLE IF NOT EXISTS events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL UNIQUE,
	source_gateway_id TEXT NOT NULL,
	device_id TEXT NOT NULL,
	device_type TEXT NOT NULL,
	metric TEXT NOT NULL,
	value REAL NOT NULL,
	unit TEXT NOT NULL DEFAULT '',
	labels TEXT NOT NULL DEFAULT '{}',
	occurred_at TEXT NOT NULL,
	received_at TEXT NOT NULL,
	status TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_device_occurred ON events(device_id, occurred_at);
`,
	`
CREATE TABLE IF NOT EXISTS rules (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	name TEXT NOT NULL,
	description TEXT NOT NULL DEFAULT '',
	priority INTEGER NOT NULL,
	enabled INTEGER NOT NULL DEFAULT 1,
	routing_mode TEXT NOT NULL DEFAULT 'short_circuit',
	match TEXT NOT NULL,
	actions TEXT NOT NULL,
	version INTEGER NOT NULL DEFAULT 1,
	status TEXT NOT NULL DEFAULT 'active',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	archived_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_rules_priority ON rules(priority);
`,
	`
CREATE TABLE IF NOT EXISTS rule_history (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	rule_id INTEGER NOT NULL,
	version INTEGER NOT NULL,
	snapshot TEXT NOT NULL,
	change_reason TEXT NOT NULL DEFAULT '',
	changed_by TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rule_history_rule_version ON rule_history(rule_id, version);
`,
	`
CREATE TABLE IF NOT EXISTS traces (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL,
	rule_id INTEGER NOT NULL,
	rule_version INTEGER NOT NULL,
	matched INTEGER NOT NULL,
	action_type TEXT NOT NULL,
	action_status TEXT NOT NULL,
	attempt INTEGER NOT NULL,
	error_message TEXT NOT NULL DEFAULT '',
	duration_ms INTEGER NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_traces_event ON traces(event_id);
CREATE INDEX IF NOT EXISTS idx_traces_rule_created ON traces(rule_id, created_at);
`,
	`
CREATE TABLE IF NOT EXISTS dead_letters (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	trace_id INTEGER NOT NULL,
	event_id TEXT NOT NULL,
	rule_id INTEGER NOT NULL,
	rule_version INTEGER NOT NULL,
	action_type TEXT NOT NULL,
	payload TEXT NOT NULL,
	failure_reason TEXT NOT NULL,
	retry_count INTEGER NOT NULL DEFAULT 0,
	next_retry_at TEXT,
	status TEXT NOT NULL DEFAULT 'open',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dead_letters_status_next ON dead_letters(status, next_retry_at);
`,
	`
CREATE TABLE IF NOT EXISTS archives (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL,
	target TEXT NOT NULL,
	payload TEXT NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_archives_event ON archives(event_id);
CREATE INDEX IF NOT EXISTS idx_archives_created ON archives(created_at);
`,
	`
CREATE TABLE IF NOT EXISTS alerts (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL,
	device_id TEXT NOT NULL,
	metric TEXT NOT NULL,
	value REAL NOT NULL,
	unit TEXT NOT NULL DEFAULT '',
	target TEXT NOT NULL,
	payload TEXT NOT NULL,
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_device ON alerts(device_id, created_at);
`,
	`
CREATE TABLE IF NOT EXISTS audit_log (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	event_type TEXT NOT NULL,
	entity_type TEXT NOT NULL,
	entity_id TEXT NOT NULL,
	actor TEXT NOT NULL DEFAULT '',
	metadata TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_entity ON audit_log(entity_type, entity_id);
CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_log(created_at);
`,
	`
ALTER TABLE alerts ADD COLUMN state_key TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_alerts_state_key ON alerts(state_key, created_at);
`,
}

// migrate applies all pending migrations in a transaction.
func migrate(db *sql.DB) error {
	if _, err := db.Exec(createMigrationsTable); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	applied := map[int]bool{}
	rows, err := tx.Query(`SELECT version FROM schema_migrations`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			rows.Close()
			return err
		}
		applied[v] = true
	}
	rows.Close()

	for i, m := range migrations {
		version := i + 1
		if applied[version] {
			continue
		}
		if _, err := tx.Exec(m); err != nil {
			return fmt.Errorf("migration %d: %w", version, err)
		}
		if _, err := tx.Exec(`INSERT INTO schema_migrations(version, applied_at) VALUES(?, datetime('now'))`, version); err != nil {
			return err
		}
	}
	return tx.Commit()
}
