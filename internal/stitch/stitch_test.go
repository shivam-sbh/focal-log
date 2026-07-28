package stitch

import (
	"context"
	"testing"
	"time"
)

func TestRun_JoinsContinuationLines(t *testing.T) {
	s := New(DefaultTimestampPattern, time.Second)
	in := make(chan string, 10)
	out := make(chan string, 10)

	go s.Run(context.Background(), in, out)

	in <- "2026-07-29T10:00:00 ERROR boom"
	in <- "  at foo.bar()"
	in <- "  at baz.qux()"
	in <- "2026-07-29T10:00:01 INFO ok"
	close(in)

	rec1 := recv(t, out)
	want1 := "2026-07-29T10:00:00 ERROR boom\n  at foo.bar()\n  at baz.qux()"
	if rec1 != want1 {
		t.Fatalf("got %q want %q", rec1, want1)
	}
	rec2 := recv(t, out)
	if rec2 != "2026-07-29T10:00:01 INFO ok" {
		t.Fatalf("got %q", rec2)
	}
}

func TestRun_IdleFlush(t *testing.T) {
	s := New(DefaultTimestampPattern, 50*time.Millisecond)
	in := make(chan string, 10)
	out := make(chan string, 10)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx, in, out)

	in <- "2026-07-29T10:00:00 ERROR boom"
	in <- "  at foo.bar()"

	rec := recv(t, out)
	want := "2026-07-29T10:00:00 ERROR boom\n  at foo.bar()"
	if rec != want {
		t.Fatalf("got %q want %q (idle flush should fire without new boundary line)", rec, want)
	}
}

func recv(t *testing.T, out <-chan string) string {
	t.Helper()
	select {
	case r := <-out:
		return r
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for record")
		return ""
	}
}
