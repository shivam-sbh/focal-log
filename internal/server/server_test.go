package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shivam-sbh/focal-log/internal/store"
)

func newTestServer(t *testing.T) (http.Handler, *store.Store, *Stats) {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	stats := NewStats()
	return New(db, stats), db, stats
}

func get(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func write(t *testing.T, db *store.Store, source string, id int, template, body string) {
	t.Helper()
	now := time.Unix(1000, 0)
	c := store.Cluster{Source: source, ClusterID: id, Template: template, Count: 1, First: now, Last: now}
	if err := db.Write(c, body, now); err != nil {
		t.Fatal(err)
	}
}

func TestClusters_ReturnsStoredClusters(t *testing.T) {
	handler, db, _ := newTestServer(t)
	write(t, db, "api", 0, "user <*> logged in", "user 1 logged in")

	w := get(t, handler, "/api/clusters")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}

	var got struct {
		Clusters []clusterJSON     `json:"clusters"`
		Dropped  map[string]uint64 `json:"dropped"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Clusters) != 1 {
		t.Fatalf("clusters = %d, want 1", len(got.Clusters))
	}
	if got.Clusters[0].Template != "user <*> logged in" {
		t.Fatalf("template = %q", got.Clusters[0].Template)
	}
	if got.Clusters[0].Last != time.Unix(1000, 0).UnixMilli() {
		t.Fatalf("last = %d, want %d", got.Clusters[0].Last, time.Unix(1000, 0).UnixMilli())
	}
}

func TestClusters_ReportsDropped(t *testing.T) {
	handler, _, stats := newTestServer(t)
	stats.Set("api", 7)

	var got struct {
		Dropped map[string]uint64 `json:"dropped"`
	}
	if err := json.Unmarshal(get(t, handler, "/api/clusters").Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Dropped["api"] != 7 {
		t.Fatalf("dropped = %v, want 7", got.Dropped)
	}
}

func TestClusters_EmptyStoreReturnsArrayNotNull(t *testing.T) {
	handler, _, _ := newTestServer(t)

	// The UI calls .filter on this, so a JSON null would break the dashboard.
	if body := get(t, handler, "/api/clusters").Body.String(); !strings.Contains(body, `"clusters":[]`) {
		t.Fatalf("body = %s, want an empty array", body)
	}
}

// writeAt stores a cluster with the count and timestamp the filters read.
func writeAt(t *testing.T, db *store.Store, source string, id int, template string, count int, at time.Time) {
	t.Helper()
	c := store.Cluster{Source: source, ClusterID: id, Template: template, Count: count, First: at, Last: at}
	if err := db.Write(c, template, at); err != nil {
		t.Fatal(err)
	}
}

func clusters(t *testing.T, handler http.Handler, path string) []clusterJSON {
	t.Helper()
	w := get(t, handler, path)
	if w.Code != http.StatusOK {
		t.Fatalf("GET %s = %d, want 200", path, w.Code)
	}
	var got struct {
		Clusters []clusterJSON `json:"clusters"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return got.Clusters
}

func TestClusters_Filters(t *testing.T) {
	handler, db, _ := newTestServer(t)
	old := time.Unix(1000, 0)
	recent := time.Unix(9000, 0)
	writeAt(t, db, "api", 0, "GET <*> 200", 412, recent)
	writeAt(t, db, "api", 1, "ERROR upstream timeout", 3, recent)
	writeAt(t, db, "worker", 0, "job <*> complete", 38, old)

	tests := []struct {
		path string
		want int
	}{
		{"/api/clusters", 3},
		{"/api/clusters?source=api", 2},
		{"/api/clusters?since=" + strconv.FormatInt(time.Unix(5000, 0).UnixMilli(), 10), 2},
		{"/api/clusters?contains=timeout", 1},
		{"/api/clusters?min_count=38", 2},
		{"/api/clusters?level=error", 1},
		{"/api/clusters?limit=1", 1},
		{"/api/clusters?source=api&level=error", 1},
	}
	for _, tt := range tests {
		if got := clusters(t, handler, tt.path); len(got) != tt.want {
			t.Errorf("GET %s returned %d clusters, want %d", tt.path, len(got), tt.want)
		}
	}
}

func TestClusters_RejectsBadParams(t *testing.T) {
	handler, _, _ := newTestServer(t)

	for _, path := range []string{
		"/api/clusters?level=warn",
		"/api/clusters?since=yesterday",
		"/api/clusters?limit=0",
		"/api/clusters?min_count=-1",
	} {
		if code := get(t, handler, path).Code; code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", path, code)
		}
	}
}

func TestSources_SummarisesActivity(t *testing.T) {
	handler, db, _ := newTestServer(t)
	writeAt(t, db, "worker", 0, "a", 1, time.Unix(1000, 0))
	writeAt(t, db, "api", 0, "b", 1, time.Unix(9000, 0))
	writeAt(t, db, "api", 1, "c", 1, time.Unix(9000, 0))

	var got struct {
		Sources []sourceJSON `json:"sources"`
	}
	if err := json.Unmarshal(get(t, handler, "/api/sources").Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Sources) != 2 {
		t.Fatalf("sources = %+v, want 2", got.Sources)
	}
	if got.Sources[0].Name != "api" || got.Sources[0].Clusters != 2 {
		t.Fatalf("first source = %+v, want api with 2 clusters", got.Sources[0])
	}
	if got.Sources[0].Last != time.Unix(9000, 0).UnixMilli() {
		t.Fatalf("last = %d, want milliseconds", got.Sources[0].Last)
	}
}

func TestSearch_MatchesRecordBodies(t *testing.T) {
	handler, db, _ := newTestServer(t)
	write(t, db, "api", 0, "t", "order 88 failed")
	write(t, db, "api", 0, "t", "unrelated")

	var got struct {
		Matches []matchJSON `json:"matches"`
	}
	if err := json.Unmarshal(get(t, handler, "/api/search?q=order+88").Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Matches) != 1 || got.Matches[0].Body != "order 88 failed" {
		t.Fatalf("matches = %+v, want the one order line", got.Matches)
	}
	if got.Matches[0].Source != "api" {
		t.Fatalf("source = %q, want api", got.Matches[0].Source)
	}
}

func TestSearch_RejectsBadRequests(t *testing.T) {
	handler, _, _ := newTestServer(t)

	for _, path := range []string{
		"/api/search",
		"/api/search?q=",
		"/api/search?q=boom&limit=0",
		"/api/search?q=boom&since=nope",
	} {
		if code := get(t, handler, path).Code; code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", path, code)
		}
	}
}

func TestEmptyResultsAreArraysNotNull(t *testing.T) {
	handler, _, _ := newTestServer(t)

	// Callers index into these, so a JSON null would break them.
	for path, key := range map[string]string{
		"/api/sources":       `"sources":[]`,
		"/api/search?q=boom": `"matches":[]`,
	} {
		if body := get(t, handler, path).Body.String(); !strings.Contains(body, key) {
			t.Errorf("GET %s = %s, want %s", path, body, key)
		}
	}
}

func TestRecords_FiltersByCluster(t *testing.T) {
	handler, db, _ := newTestServer(t)
	write(t, db, "api", 0, "t", "wanted")
	write(t, db, "api", 1, "t", "other")

	var got struct {
		Records []recordJSON `json:"records"`
	}
	if err := json.Unmarshal(get(t, handler, "/api/records?source=api&cluster=0").Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Records) != 1 || got.Records[0].Body != "wanted" {
		t.Fatalf("records = %+v, want just the cluster 0 record", got.Records)
	}
}

func TestRecords_RejectsBadRequests(t *testing.T) {
	handler, _, _ := newTestServer(t)

	for _, path := range []string{
		"/api/records?cluster=0",
		"/api/records?source=api",
		"/api/records?source=api&cluster=abc",
		"/api/records?source=api&cluster=0&limit=0",
	} {
		if code := get(t, handler, path).Code; code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", path, code)
		}
	}
}

func TestServesEmbeddedUI(t *testing.T) {
	handler, _, _ := newTestServer(t)

	w := get(t, handler, "/")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	if !strings.Contains(w.Body.String(), "focal-log") {
		t.Fatal("index.html was not served")
	}
}
