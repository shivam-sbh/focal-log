// Package server exposes the focal-log dashboard: a small JSON API over the
// store plus the single-page UI. The UI is embedded in the binary so the
// daemon stays one zero-config download with no build step.
package server

import (
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/shivam-sbh/focal-log/internal/store"
)

//go:embed static
var assets embed.FS

const (
	defaultRecordLimit = 20
	maxRecordLimit     = 200
	defaultSearchLimit = 20
	maxSearchLimit     = 200
)

// Stats holds the runtime counters the store doesn't persist. Dropped counts
// describe this process's ring buffers, not history, so persisting them would
// misreport after a restart.
type Stats struct {
	mu      sync.Mutex
	dropped map[string]uint64
}

func NewStats() *Stats {
	return &Stats{dropped: make(map[string]uint64)}
}

// Set records the running dropped total for one source.
func (s *Stats) Set(source string, dropped uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropped[source] = dropped
}

func (s *Stats) snapshot() map[string]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]uint64, len(s.dropped))
	for source, n := range s.dropped {
		out[source] = n
	}
	return out
}

// New returns the dashboard handler serving both the API and the UI.
func New(db *store.Store, stats *Stats) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/clusters", handleClusters(db, stats))
	mux.HandleFunc("/api/records", handleRecords(db))
	mux.HandleFunc("/api/sources", handleSources(db))
	mux.HandleFunc("/api/search", handleSearch(db))

	ui, err := fs.Sub(assets, "static")
	if err != nil {
		// The tree is fixed at build time; a failure here means the binary
		// itself is malformed.
		panic(err)
	}
	mux.Handle("/", http.FileServer(http.FS(ui)))
	return mux
}

type clusterJSON struct {
	Source    string `json:"source"`
	ClusterID int    `json:"clusterId"`
	Template  string `json:"template"`
	Count     int    `json:"count"`
	First     int64  `json:"first"`
	Last      int64  `json:"last"`
}

func handleClusters(db *store.Store, stats *Stats) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		filter := store.Filter{
			Source:   query.Get("source"),
			Contains: query.Get("contains"),
			Level:    query.Get("level"),
		}
		if filter.Level != "" && filter.Level != store.LevelError {
			fail(w, http.StatusBadRequest, `level must be "`+store.LevelError+`"`)
			return
		}

		var err error
		if filter.Since, err = parseSince(query.Get("since")); err != nil {
			fail(w, http.StatusBadRequest, "since "+err.Error())
			return
		}
		if filter.MinCount, err = parsePositive(query.Get("min_count")); err != nil {
			fail(w, http.StatusBadRequest, "min_count "+err.Error())
			return
		}
		if filter.Limit, err = parsePositive(query.Get("limit")); err != nil {
			fail(w, http.StatusBadRequest, "limit "+err.Error())
			return
		}

		clusters, err := db.Clusters(filter)
		if err != nil {
			fail(w, http.StatusInternalServerError, err.Error())
			return
		}

		out := struct {
			Clusters []clusterJSON     `json:"clusters"`
			Dropped  map[string]uint64 `json:"dropped"`
		}{
			Clusters: make([]clusterJSON, 0, len(clusters)),
			Dropped:  stats.snapshot(),
		}
		for _, c := range clusters {
			out.Clusters = append(out.Clusters, clusterJSON{
				Source:    c.Source,
				ClusterID: c.ClusterID,
				Template:  c.Template,
				Count:     c.Count,
				First:     c.First.UnixMilli(),
				Last:      c.Last.UnixMilli(),
			})
		}
		writeJSON(w, out)
	}
}

type recordJSON struct {
	Body string `json:"body"`
	At   int64  `json:"at"`
}

func handleRecords(db *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		source := query.Get("source")
		if source == "" {
			fail(w, http.StatusBadRequest, "source is required")
			return
		}
		clusterID, err := strconv.Atoi(query.Get("cluster"))
		if err != nil {
			fail(w, http.StatusBadRequest, "cluster must be an integer")
			return
		}

		limit := defaultRecordLimit
		if raw := query.Get("limit"); raw != "" {
			limit, err = strconv.Atoi(raw)
			if err != nil || limit < 1 {
				fail(w, http.StatusBadRequest, "limit must be a positive integer")
				return
			}
			if limit > maxRecordLimit {
				limit = maxRecordLimit
			}
		}

		records, err := db.Records(source, clusterID, limit)
		if err != nil {
			fail(w, http.StatusInternalServerError, err.Error())
			return
		}

		out := struct {
			Records []recordJSON `json:"records"`
		}{Records: make([]recordJSON, 0, len(records))}
		for _, rec := range records {
			out.Records = append(out.Records, recordJSON{Body: rec.Body, At: rec.At.UnixMilli()})
		}
		writeJSON(w, out)
	}
}

type sourceJSON struct {
	Name     string `json:"name"`
	Clusters int    `json:"clusters"`
	Last     int64  `json:"last"`
}

func handleSources(db *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sources, err := db.Sources()
		if err != nil {
			fail(w, http.StatusInternalServerError, err.Error())
			return
		}

		out := struct {
			Sources []sourceJSON `json:"sources"`
		}{Sources: make([]sourceJSON, 0, len(sources))}
		for _, s := range sources {
			out.Sources = append(out.Sources, sourceJSON{
				Name:     s.Name,
				Clusters: s.Clusters,
				Last:     s.Last.UnixMilli(),
			})
		}
		writeJSON(w, out)
	}
}

type matchJSON struct {
	Source    string `json:"source"`
	ClusterID int    `json:"clusterId"`
	Body      string `json:"body"`
	At        int64  `json:"at"`
}

func handleSearch(db *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		q := query.Get("q")
		if q == "" {
			fail(w, http.StatusBadRequest, "q is required")
			return
		}

		since, err := parseSince(query.Get("since"))
		if err != nil {
			fail(w, http.StatusBadRequest, "since "+err.Error())
			return
		}
		limit, err := parsePositive(query.Get("limit"))
		if err != nil {
			fail(w, http.StatusBadRequest, "limit "+err.Error())
			return
		}
		// Unlike clusters, a search scans every record body, so it is always
		// bounded whether or not the caller asked for a limit.
		if limit == 0 {
			limit = defaultSearchLimit
		}
		if limit > maxSearchLimit {
			limit = maxSearchLimit
		}

		matches, err := db.Search(q, since, limit)
		if err != nil {
			fail(w, http.StatusInternalServerError, err.Error())
			return
		}

		out := struct {
			Matches []matchJSON `json:"matches"`
		}{Matches: make([]matchJSON, 0, len(matches))}
		for _, m := range matches {
			out.Matches = append(out.Matches, matchJSON{
				Source:    m.Source,
				ClusterID: m.ClusterID,
				Body:      m.Body,
				At:        m.At.UnixMilli(),
			})
		}
		writeJSON(w, out)
	}
}

// parsePositive reads an optional positive integer parameter. An empty value
// yields 0, which every caller reads as "unset".
func parsePositive(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, errors.New("must be a positive integer")
	}
	return n, nil
}

// parseSince reads an optional epoch-millisecond lower bound. An empty value
// yields the zero time, which means no bound.
func parseSince(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, nil
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 {
		return time.Time{}, errors.New("must be epoch milliseconds")
	}
	return time.UnixMilli(ms), nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": message})
}
