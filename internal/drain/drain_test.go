package drain

import (
	"testing"
	"time"
)

func TestAdd_ClustersSimilarLines(t *testing.T) {
	d := New(0.7)
	now := time.Now()

	c1 := d.Add("user 123 logged in", now)
	c2 := d.Add("user 456 logged in", now)

	if c1.ID != c2.ID {
		t.Fatalf("expected same cluster, got %d and %d", c1.ID, c2.ID)
	}
	if c1.Count != 2 {
		t.Fatalf("count = %d, want 2", c1.Count)
	}
	if got := c1.Template(); got != "user <*> logged in" {
		t.Fatalf("template = %q, want %q", got, "user <*> logged in")
	}
}

func TestAdd_SeparatesDistinctLines(t *testing.T) {
	d := New(0.7)
	now := time.Now()

	c1 := d.Add("user 123 logged in", now)
	c2 := d.Add("connection refused on port 8080", now)

	if c1.ID == c2.ID {
		t.Fatal("expected distinct clusters for unrelated lines")
	}
	if len(d.Clusters()) != 2 {
		t.Fatalf("clusters = %d, want 2", len(d.Clusters()))
	}
}

func TestAdd_TracksFirstAndLastOccurrence(t *testing.T) {
	d := New(0.7)
	t1 := time.Now()
	t2 := t1.Add(time.Minute)

	d.Add("user 1 logged in", t1)
	c := d.Add("user 2 logged in", t2)

	if !c.First.Equal(t1) {
		t.Fatalf("First = %v, want %v", c.First, t1)
	}
	if !c.Last.Equal(t2) {
		t.Fatalf("Last = %v, want %v", c.Last, t2)
	}
}

func TestAdd_DifferentTokenCountsNeverMatch(t *testing.T) {
	d := New(0.5)
	now := time.Now()

	c1 := d.Add("short line", now)
	c2 := d.Add("a much longer line here", now)

	if c1.ID == c2.ID {
		t.Fatal("lines with different token counts must not cluster together")
	}
}
