package sources

import (
	"database/sql"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// StatsDB records per-source HTTP event statistics in a SQLite database.
// The final_only flag controls whether every attempt is logged or just the
// terminal outcome (success or last failure).
type StatsDB struct {
	db   *sql.DB
	mu   sync.Mutex
	path string
}

// NewStatsDB opens (or creates) a SQLite database at path and initialises the schema.
func NewStatsDB(path string) (*StatsDB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}

	if _, err := db.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		db.Close()
		return nil, err
	}

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS http_events (
			id       INTEGER PRIMARY KEY AUTOINCREMENT,
			time     TEXT    NOT NULL,
			source   TEXT    NOT NULL,
			url      TEXT    NOT NULL,
			status   INTEGER,
			success  INTEGER NOT NULL,  -- 1 = success, 0 = error
			attempts INTEGER NOT NULL,  -- total attempts made (1 = first try succeeded)
			error    TEXT               -- last error message; NULL on success
		);

		CREATE VIEW IF NOT EXISTS source_summary AS
		SELECT
			source,
			COUNT(*)                                    AS total_requests,
			SUM(success)                                AS successes,
			SUM(1 - success)                            AS errors,
			ROUND(100.0 * SUM(success) / COUNT(*), 1)  AS success_rate_pct,
			ROUND(AVG(attempts), 2)                     AS avg_attempts
		FROM http_events
		GROUP BY source
		ORDER BY total_requests DESC;
	`)
	if err != nil {
		db.Close()
		return nil, err
	}

	return &StatsDB{db: db, path: path}, nil
}

// RecordSuccess records a successful HTTP request. Safe to call from multiple goroutines.
func (s *StatsDB) RecordSuccess(source, url string, status, attempts int) {
	if s == nil {
		return
	}
	s.insert(source, url, status, true, attempts, "")
}

// RecordError records a final HTTP failure (after all retries). Safe to call from multiple goroutines.
func (s *StatsDB) RecordError(source, url string, status, attempts int, errMsg string) {
	if s == nil {
		return
	}
	s.insert(source, url, status, false, attempts, errMsg)
}

func (s *StatsDB) insert(source, url string, status int, success bool, attempts int, errMsg string) {
	successInt := 0
	if success {
		successInt = 1
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	//nolint:errcheck – best-effort; don't let a stats write block the caller
	s.db.Exec(
		`INSERT INTO http_events (time, source, url, status, success, attempts, error)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		time.Now().UTC().Format(time.RFC3339),
		source, url, status, successInt, attempts,
		nullableString(errMsg),
	)
}

// HasRecords reports whether any events were recorded.
func (s *StatsDB) HasRecords() bool {
	if s == nil {
		return false
	}
	var n int
	s.db.QueryRow("SELECT COUNT(*) FROM http_events").Scan(&n)
	return n > 0
}

// Path returns the file path of this database.
func (s *StatsDB) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Close closes the underlying database.
func (s *StatsDB) Close() error {
	if s == nil {
		return nil
	}
	return s.db.Close()
}

// nullableString returns nil for empty strings so the DB column is NULL rather than "".
func nullableString(s string) interface{} {
	if s == "" {
		return nil
	}
	return s
}
