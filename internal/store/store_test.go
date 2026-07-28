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

	got, err := s.Clusters()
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

	got, err := s.Clusters()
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

	got, err := reopened.Clusters()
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
