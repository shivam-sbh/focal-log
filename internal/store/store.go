// Package store persists clustered log records in SQLite. WAL mode lets the
// daemon write while a reader (the dashboard, later) queries concurrently.
package store

import (
	"database/sql"
	"fmt"
	"strings"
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

// LevelError selects clusters whose template looks like a failure. There is no
// severity column — the level is never parsed at ingest — so this is a text
// match and will occasionally catch a benign line like "error_count=0".
const LevelError = "error"

var errorPatterns = []string{"error", "fatal", "panic", "exception", "traceback"}

// Filter narrows a cluster query. The zero value matches every cluster.
type Filter struct {
	Source   string
	Since    time.Time
	Contains string
	Level    string
	MinCount int
	Limit    int
}

// Clusters returns the stored clusters matching f, most recently active first.
func (s *Store) Clusters(f Filter) ([]Cluster, error) {
	query := `
		SELECT source, cluster_id, template, count, first_seen, last_seen
		FROM clusters`
	var (
		where []string
		args  []any
	)
	if f.Source != "" {
		where = append(where, "source = ?")
		args = append(args, f.Source)
	}
	if !f.Since.IsZero() {
		where = append(where, "last_seen >= ?")
		args = append(args, f.Since.UnixNano())
	}
	if f.Contains != "" {
		where = append(where, `template LIKE ? ESCAPE '\'`)
		args = append(args, "%"+escapeLike(f.Contains)+"%")
	}
	if f.MinCount > 0 {
		where = append(where, "count >= ?")
		args = append(args, f.MinCount)
	}
	switch f.Level {
	case "":
	case LevelError:
		matches := make([]string, 0, len(errorPatterns))
		for _, pattern := range errorPatterns {
			matches = append(matches, "template LIKE ?")
			args = append(args, "%"+pattern+"%")
		}
		where = append(where, "("+strings.Join(matches, " OR ")+")")
	default:
		return nil, fmt.Errorf("store: unknown level %q", f.Level)
	}
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY last_seen DESC"
	if f.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, f.Limit)
	}

	rows, err := s.db.Query(query, args...)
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

// Source summarises one log source, so a caller can learn what is being
// collected without pulling every cluster.
type Source struct {
	Name     string
	Clusters int
	Last     time.Time
}

// Sources returns every source that has produced a cluster, most recently
// active first.
func (s *Store) Sources() ([]Source, error) {
	rows, err := s.db.Query(`
		SELECT source, COUNT(*), MAX(last_seen)
		FROM clusters GROUP BY source ORDER BY MAX(last_seen) DESC`)
	if err != nil {
		return nil, fmt.Errorf("store: query sources: %w", err)
	}
	defer rows.Close()

	var out []Source
	for rows.Next() {
		var src Source
		var last int64
		if err := rows.Scan(&src.Name, &src.Clusters, &last); err != nil {
			return nil, fmt.Errorf("store: scan source: %w", err)
		}
		src.Last = time.Unix(0, last)
		out = append(out, src)
	}
	return out, rows.Err()
}

// Match is one record body that matched a search, with the cluster it belongs
// to so the caller can drill into the rest of that cluster.
type Match struct {
	Source    string
	ClusterID int
	Body      string
	At        time.Time
}

// Search returns records whose body contains query, newest first. This is an
// unindexed scan, so callers should keep limit small.
func (s *Store) Search(query string, since time.Time, limit int) ([]Match, error) {
	sql := `
		SELECT source, cluster_id, body, at FROM records
		WHERE body LIKE ? ESCAPE '\'`
	args := []any{"%" + escapeLike(query) + "%"}
	if !since.IsZero() {
		sql += " AND at >= ?"
		args = append(args, since.UnixNano())
	}
	sql += " ORDER BY id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.Query(sql, args...)
	if err != nil {
		return nil, fmt.Errorf("store: search records: %w", err)
	}
	defer rows.Close()

	var out []Match
	for rows.Next() {
		var m Match
		var at int64
		if err := rows.Scan(&m.Source, &m.ClusterID, &m.Body, &at); err != nil {
			return nil, fmt.Errorf("store: scan match: %w", err)
		}
		m.At = time.Unix(0, at)
		out = append(out, m)
	}
	return out, rows.Err()
}

// escapeLike neutralises LIKE's wildcards so a user searching for "50%" gets
// literal matches rather than everything.
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}
