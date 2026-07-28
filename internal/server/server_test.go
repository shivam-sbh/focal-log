package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
