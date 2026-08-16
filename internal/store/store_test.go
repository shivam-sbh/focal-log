package store

import (
	"path/filepath"
	"testing"
	"time"
)

func openTemp(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "focal-log.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, path
}

func TestWrite_UpsertsClusterStats(t *testing.T) {
	s, _ := openTemp(t)
	t1 := time.Unix(1000, 0)
	t2 := time.Unix(2000, 0)

	c := Cluster{Source: "api", ClusterID: 0, Template: "user <*> logged in", Count: 1, First: t1, Last: t1}
	if err := s.Write(c, "user 1 logged in", t1); err != nil {
		t.Fatal(err)
	}
	c.Count, c.Last = 2, t2
	if err := s.Write(c, "user 2 logged in", t2); err != nil {
		t.Fatal(err)
	}

	got, err := s.Clusters(Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("clusters = %d, want 1 (second write should update, not insert)", len(got))
	}
	if got[0].Count != 2 {
		t.Fatalf("count = %d, want 2", got[0].Count)
	}
	if !got[0].First.Equal(t1) {
		t.Fatalf("first_seen = %v, want %v (must not be overwritten)", got[0].First, t1)
	}
	if !got[0].Last.Equal(t2) {
		t.Fatalf("last_seen = %v, want %v", got[0].Last, t2)
	}
}

func TestWrite_SeparatesSources(t *testing.T) {
	s, _ := openTemp(t)
	now := time.Unix(1000, 0)

	// Same cluster ID from different sources must not collide.
	for _, source := range []string{"api", "worker"} {
		c := Cluster{Source: source, ClusterID: 0, Template: "hello", Count: 1, First: now, Last: now}
		if err := s.Write(c, "hello", now); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.Clusters(Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("clusters = %d, want 2", len(got))
	}
}

func TestRecords_FiltersBySourceAndCluster(t *testing.T) {
	s, _ := openTemp(t)
	now := time.Unix(1000, 0)

	write := func(source string, id int, body string) {
		c := Cluster{Source: source, ClusterID: id, Template: "t", Count: 1, First: now, Last: now}
		if err := s.Write(c, body, now); err != nil {
			t.Fatal(err)
		}
	}
	write("api", 0, "first")
	write("api", 0, "second")
	write("api", 1, "other cluster")
	write("worker", 0, "other source")

	got, err := s.Records("api", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	// Newest first, so the dashboard shows the latest sample without paging.
	want := []string{"second", "first"}
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Body != want[i] {
			t.Fatalf("record %d = %q, want %q", i, got[i].Body, want[i])
		}
	}
}

func TestRecords_RespectsLimit(t *testing.T) {
	s, _ := openTemp(t)
	now := time.Unix(1000, 0)
	c := Cluster{Source: "api", ClusterID: 0, Template: "t", Count: 1, First: now, Last: now}
	for i := 0; i < 5; i++ {
		if err := s.Write(c, "line", now); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.Records("api", 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d records, want 2", len(got))
	}
}

// writeCluster stores one cluster with control over the fields the filters read.
func writeCluster(t *testing.T, s *Store, source string, id int, template string, count int, last time.Time) {
	t.Helper()
	c := Cluster{Source: source, ClusterID: id, Template: template, Count: count, First: last, Last: last}
	if err := s.Write(c, template, last); err != nil {
		t.Fatal(err)
	}
}

func templates(clusters []Cluster) []string {
	out := make([]string, 0, len(clusters))
	for _, c := range clusters {
		out = append(out, c.Template)
	}
	return out
}

func TestClusters_Filters(t *testing.T) {
	s, _ := openTemp(t)
	old := time.Unix(1000, 0)
	recent := time.Unix(9000, 0)

	writeCluster(t, s, "api", 0, "GET <*> 200", 412, recent)
	writeCluster(t, s, "api", 1, "ERROR upstream timeout", 3, recent)
	writeCluster(t, s, "worker", 0, "job <*> complete", 38, old)
	writeCluster(t, s, "worker", 1, "FATAL queue unreachable", 1, old)

	tests := []struct {
		name   string
		filter Filter
		want   []string
	}{
		{"all", Filter{}, []string{"GET <*> 200", "ERROR upstream timeout", "job <*> complete", "FATAL queue unreachable"}},
		{"source", Filter{Source: "worker"}, []string{"job <*> complete", "FATAL queue unreachable"}},
		{"since", Filter{Since: time.Unix(5000, 0)}, []string{"GET <*> 200", "ERROR upstream timeout"}},
		{"contains", Filter{Contains: "timeout"}, []string{"ERROR upstream timeout"}},
		{"min count", Filter{MinCount: 38}, []string{"GET <*> 200", "job <*> complete"}},
		{"level", Filter{Level: LevelError}, []string{"ERROR upstream timeout", "FATAL queue unreachable"}},
		{"combined", Filter{Source: "api", Level: LevelError}, []string{"ERROR upstream timeout"}},
		{"limit", Filter{Limit: 1}, []string{"GET <*> 200"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := s.Clusters(tt.filter)
			if err != nil {
				t.Fatal(err)
			}
			// Ordering within one last_seen is unspecified, so compare as sets.
			if len(got) != len(tt.want) {
				t.Fatalf("got %v, want %v", templates(got), tt.want)
			}
			seen := make(map[string]bool, len(got))
			for _, c := range got {
				seen[c.Template] = true
			}
			for _, want := range tt.want {
				if !seen[want] {
					t.Fatalf("got %v, want %v", templates(got), tt.want)
				}
			}
		})
	}
}

func TestClusters_RejectsUnknownLevel(t *testing.T) {
	s, _ := openTemp(t)
	if _, err := s.Clusters(Filter{Level: "warn"}); err == nil {
		t.Fatal("want an error for an unsupported level, got nil")
	}
}

func TestClusters_ContainsTreatsWildcardsLiterally(t *testing.T) {
	s, _ := openTemp(t)
	now := time.Unix(1000, 0)
	writeCluster(t, s, "api", 0, "disk 90% full", 1, now)
	writeCluster(t, s, "api", 1, "request served", 1, now)

	got, err := s.Clusters(Filter{Contains: "90%"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Template != "disk 90% full" {
		t.Fatalf("got %v, want only the literal match", templates(got))
	}
}

func TestSources_CountsAndOrdersByActivity(t *testing.T) {
	s, _ := openTemp(t)
	writeCluster(t, s, "worker", 0, "a", 1, time.Unix(1000, 0))
	writeCluster(t, s, "api", 0, "b", 1, time.Unix(9000, 0))
	writeCluster(t, s, "api", 1, "c", 1, time.Unix(9000, 0))

	got, err := s.Sources()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d sources, want 2", len(got))
	}
	if got[0].Name != "api" || got[0].Clusters != 2 {
		t.Fatalf("got %+v, want api with 2 clusters first", got[0])
	}
	if !got[0].Last.Equal(time.Unix(9000, 0)) {
		t.Fatalf("last = %v, want the newest cluster's time", got[0].Last)
	}
}

func TestSearch_MatchesBodiesNewestFirst(t *testing.T) {
	s, _ := openTemp(t)
	now := time.Unix(1000, 0)
	c := Cluster{Source: "api", ClusterID: 0, Template: "t", Count: 1, First: now, Last: now}
	for _, body := range []string{"order 88 created", "unrelated", "order 88 shipped"} {
		if err := s.Write(c, body, now); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.Search("order 88", time.Time{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Body != "order 88 shipped" {
		t.Fatalf("got %+v, want both order lines newest first", got)
	}
	if got[0].Source != "api" || got[0].ClusterID != 0 {
		t.Fatalf("got %+v, want the owning cluster reported", got[0])
	}
}

func TestSearch_HonoursSinceAndLimit(t *testing.T) {
	s, _ := openTemp(t)
	old := time.Unix(1000, 0)
	recent := time.Unix(9000, 0)
	c := Cluster{Source: "api", ClusterID: 0, Template: "t", Count: 1, First: old, Last: recent}
	if err := s.Write(c, "boom old", old); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := s.Write(c, "boom new", recent); err != nil {
			t.Fatal(err)
		}
	}

	got, err := s.Search("boom", time.Unix(5000, 0), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d matches, want the 3 recent ones", len(got))
	}

	got, err = s.Search("boom", time.Time{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d matches, want limit of 2", len(got))
	}
}

func TestOpen_PersistsAcrossReopen(t *testing.T) {
	s, path := openTemp(t)
	now := time.Unix(1000, 0)
	c := Cluster{Source: "api", ClusterID: 0, Template: "hello", Count: 1, First: now, Last: now}
	if err := s.Write(c, "hello", now); err != nil {
		t.Fatal(err)
	}
	s.Close()

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	got, err := reopened.Clusters(Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Template != "hello" {
		t.Fatalf("got %+v, want the cluster written before close", got)
	}
}

func TestOpen_EnablesWAL(t *testing.T) {
	s, _ := openTemp(t)
	var mode string
	if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", mode)
	}
}
