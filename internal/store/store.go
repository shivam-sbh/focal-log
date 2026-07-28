// Package store persists clustered log records in SQLite. WAL mode lets the
// daemon write while a reader (the dashboard, later) queries concurrently.
package store

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS clusters (
	source     TEXT    NOT NULL,
	cluster_id INTEGER NOT NULL,
	template   TEXT    NOT NULL,
	count      INTEGER NOT NULL,
	first_seen INTEGER NOT NULL,
	last_seen  INTEGER NOT NULL,
	PRIMARY KEY (source, cluster_id)
);

CREATE TABLE IF NOT EXISTS records (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	source     TEXT    NOT NULL,
	cluster_id INTEGER NOT NULL,
	body       TEXT    NOT NULL,
	at         INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_records_source_cluster ON records (source, cluster_id);
`

type Store struct {
	db *sql.DB
}

// Cluster is a persisted cluster row.
type Cluster struct {
	Source    string
	ClusterID int
	Template  string
	Count     int
	First     time.Time
	Last      time.Time
}

// Open opens (creating if needed) the database at path.
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA busy_timeout=5000",
		"PRAGMA synchronous=NORMAL",
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("store: %s: %w", pragma, err)
		}
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: create schema: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

// Write records one clustered log record and updates its cluster's stats.
func (s *Store) Write(c Cluster, body string, at time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("store: begin: %w", err)
	}
	defer tx.Rollback()

	_, err = tx.Exec(`
		INSERT INTO clusters (source, cluster_id, template, count, first_seen, last_seen)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (source, cluster_id) DO UPDATE SET
			template  = excluded.template,
			count     = excluded.count,
			last_seen = excluded.last_seen`,
		c.Source, c.ClusterID, c.Template, c.Count, c.First.UnixNano(), c.Last.UnixNano())
	if err != nil {
		return fmt.Errorf("store: upsert cluster: %w", err)
	}

	_, err = tx.Exec(`INSERT INTO records (source, cluster_id, body, at) VALUES (?, ?, ?, ?)`,
		c.Source, c.ClusterID, body, at.UnixNano())
	if err != nil {
		return fmt.Errorf("store: insert record: %w", err)
	}

	return tx.Commit()
}

// Record is one raw log record as it arrived, before templating.
type Record struct {
	Body string
	At   time.Time
}

// Records returns the most recent records in one cluster, newest first.
func (s *Store) Records(source string, clusterID, limit int) ([]Record, error) {
	rows, err := s.db.Query(`
		SELECT body, at FROM records
		WHERE source = ? AND cluster_id = ?
		ORDER BY id DESC LIMIT ?`, source, clusterID, limit)
	if err != nil {
		return nil, fmt.Errorf("store: query records: %w", err)
	}
	defer rows.Close()

	var out []Record
	for rows.Next() {
		var r Record
		var at int64
		if err := rows.Scan(&r.Body, &at); err != nil {
			return nil, fmt.Errorf("store: scan record: %w", err)
		}
		r.At = time.Unix(0, at)
		out = append(out, r)
	}
	return out, rows.Err()
}

// Clusters returns every stored cluster, most recently active first.
func (s *Store) Clusters() ([]Cluster, error) {
	rows, err := s.db.Query(`
		SELECT source, cluster_id, template, count, first_seen, last_seen
		FROM clusters ORDER BY last_seen DESC`)
	if err != nil {
		return nil, fmt.Errorf("store: query clusters: %w", err)
	}
	defer rows.Close()

	var out []Cluster
	for rows.Next() {
		var c Cluster
		var first, last int64
		if err := rows.Scan(&c.Source, &c.ClusterID, &c.Template, &c.Count, &first, &last); err != nil {
			return nil, fmt.Errorf("store: scan cluster: %w", err)
		}
		c.First = time.Unix(0, first)
		c.Last = time.Unix(0, last)
		out = append(out, c)
	}
	return out, rows.Err()
}
