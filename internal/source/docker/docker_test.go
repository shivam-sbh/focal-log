package docker

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"time"
)

// frame builds one multiplexed Docker log frame.
func frame(stream byte, payload string) []byte {
	var buf bytes.Buffer
	header := []byte{stream, 0, 0, 0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(header[4:8], uint32(len(payload)))
	buf.Write(header)
	buf.WriteString(payload)
	return buf.Bytes()
}

func collect(t *testing.T, stream []byte) []string {
	t.Helper()
	lines := make(chan string, 16)
	done := make(chan struct{})
	go func() {
		demux(context.Background(), bytes.NewReader(stream), lines)
		close(lines)
		close(done)
	}()

	var got []string
	for line := range lines {
		got = append(got, line)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("demux did not finish")
	}
	return got
}

func TestDemux_SplitsFramesIntoLines(t *testing.T) {
	stream := append(frame(1, "first\nsecond\n"), frame(2, "err line\n")...)

	got := collect(t, stream)
	want := []string{"first", "second", "err line"}
	if len(got) != len(want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestDemux_CarriesPartialLineAcrossFrames(t *testing.T) {
	// A log line split mid-word across two frames must arrive as one line.
	stream := append(frame(1, "hello wo"), frame(1, "rld\n")...)

	got := collect(t, stream)
	if len(got) != 1 || got[0] != "hello world" {
		t.Fatalf("got %q, want [\"hello world\"]", got)
	}
}

func TestDemux_FlushesTrailingUnterminatedLine(t *testing.T) {
	stream := frame(1, "no trailing newline")

	got := collect(t, stream)
	if len(got) != 1 || got[0] != "no trailing newline" {
		t.Fatalf("got %q, want [\"no trailing newline\"]", got)
	}
}

func TestDemux_StripsCarriageReturn(t *testing.T) {
	stream := frame(1, "windows line\r\n")

	got := collect(t, stream)
	if len(got) != 1 || got[0] != "windows line" {
		t.Fatalf("got %q, want [\"windows line\"]", got)
	}
}

func TestDemux_IgnoresTruncatedFrame(t *testing.T) {
	// Header promises 100 bytes but the stream ends early: stop cleanly
	// rather than emitting garbage or blocking.
	stream := frame(1, "complete\n")
	header := []byte{1, 0, 0, 0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(header[4:8], 100)
	stream = append(stream, header...)
	stream = append(stream, []byte("short")...)

	got := collect(t, stream)
	if len(got) != 1 || got[0] != "complete" {
		t.Fatalf("got %q, want [\"complete\"]", got)
	}
}
