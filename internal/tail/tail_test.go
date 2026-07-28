package tail

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestFollow_EmitsAppendedLines(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "tail-*.log")
	if err != nil {
		t.Fatal(err)
	}
	path := f.Name()
	f.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lines := make(chan string, 10)
	go Follow(ctx, path, lines)

	// Give Follow time to open and seek to end before we append.
	time.Sleep(50 * time.Millisecond)

	appendLine(t, path, "hello")
	appendLine(t, path, "world")

	got := []string{recvOrTimeout(t, lines), recvOrTimeout(t, lines)}
	want := []string{"hello", "world"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d: got %q want %q", i, got[i], want[i])
		}
	}
}

func TestFollow_HandlesTruncation(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "tail-*.log")
	if err != nil {
		t.Fatal(err)
	}
	path := f.Name()
	f.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lines := make(chan string, 10)
	go Follow(ctx, path, lines)

	time.Sleep(50 * time.Millisecond)
	appendLine(t, path, "before-truncate")
	if got := recvOrTimeout(t, lines); got != "before-truncate" {
		t.Fatalf("got %q want before-truncate", got)
	}

	if err := os.WriteFile(path, []byte(""), 0644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(pollInterval + 100*time.Millisecond)
	appendLine(t, path, "after-truncate")

	if got := recvOrTimeout(t, lines); got != "after-truncate" {
		t.Fatalf("got %q want after-truncate", got)
	}
}

func appendLine(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(line + "\n"); err != nil {
		t.Fatal(err)
	}
}

func recvOrTimeout(t *testing.T, lines <-chan string) string {
	t.Helper()
	select {
	case l := <-lines:
		return l
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for line")
		return ""
	}
}
