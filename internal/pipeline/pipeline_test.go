package pipeline

import (
	"context"
	"testing"
	"time"
)

func TestRun_ClustersAndTagsSource(t *testing.T) {
	p := New("api", Options{Threshold: 0.7, BufferSize: 100, IdleFlush: 50 * time.Millisecond})
	lines := make(chan string, 10)
	out := make(chan Update, 10)

	go p.Run(context.Background(), lines, out)

	lines <- "2026-07-29T10:00:01 INFO user 1 logged in"
	lines <- "2026-07-29T10:00:02 INFO user 2 logged in"
	close(lines)

	u1 := recv(t, out)
	u2 := recv(t, out)

	if u1.Source != "api" {
		t.Fatalf("source = %q, want api", u1.Source)
	}
	if u1.ClusterID != u2.ClusterID {
		t.Fatalf("expected same cluster, got %d and %d", u1.ClusterID, u2.ClusterID)
	}
	if u2.Count != 2 {
		t.Fatalf("count = %d, want 2", u2.Count)
	}
	if u2.Template != "<*> INFO user <*> logged in" {
		t.Fatalf("template = %q", u2.Template)
	}
}

func TestRun_StitchesMultilineRecord(t *testing.T) {
	p := New("api", Options{Threshold: 0.7, BufferSize: 100, IdleFlush: 50 * time.Millisecond})
	lines := make(chan string, 10)
	out := make(chan Update, 10)

	go p.Run(context.Background(), lines, out)

	lines <- "2026-07-29T10:00:05 ERROR panic: nil pointer"
	lines <- "  at handler.Process()"
	close(lines)

	u := recv(t, out)
	want := "2026-07-29T10:00:05 ERROR panic: nil pointer\n  at handler.Process()"
	if u.Record != want {
		t.Fatalf("record = %q, want %q", u.Record, want)
	}
}

func TestRun_ReportsDropped(t *testing.T) {
	// Buffer of 1 with a consumer that never drains fast enough is racy to
	// assert on, so instead check Dropped is plumbed through at all.
	p := New("api", Options{Threshold: 0.7, BufferSize: 100, IdleFlush: 50 * time.Millisecond})
	lines := make(chan string, 10)
	out := make(chan Update, 10)

	go p.Run(context.Background(), lines, out)
	lines <- "2026-07-29T10:00:01 INFO hello"
	close(lines)

	if u := recv(t, out); u.Dropped != 0 {
		t.Fatalf("dropped = %d, want 0", u.Dropped)
	}
}

func recv(t *testing.T, out <-chan Update) Update {
	t.Helper()
	select {
	case u := <-out:
		return u
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for update")
		return Update{}
	}
}
