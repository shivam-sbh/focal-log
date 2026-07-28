package ringbuffer

import (
	"strconv"
	"testing"
	"time"
)

func TestPushPop_FIFO(t *testing.T) {
	rb := New(3)
	rb.Push("a")
	rb.Push("b")
	rb.Push("c")

	for _, want := range []string{"a", "b", "c"} {
		got, ok := rb.Pop()
		if !ok || got != want {
			t.Fatalf("got %q,%v want %q", got, ok, want)
		}
	}
}

func TestPush_DropsOldestWhenFull(t *testing.T) {
	rb := New(2)
	rb.Push("a")
	rb.Push("b")
	rb.Push("c") // drops "a"

	got, _ := rb.Pop()
	if got != "b" {
		t.Fatalf("got %q want b (oldest should have been dropped)", got)
	}
	got, _ = rb.Pop()
	if got != "c" {
		t.Fatalf("got %q want c", got)
	}
	if d := rb.Dropped(); d != 1 {
		t.Fatalf("dropped = %d, want 1", d)
	}
}

func TestPop_BlocksUntilPush(t *testing.T) {
	rb := New(2)
	done := make(chan string)
	go func() {
		v, _ := rb.Pop()
		done <- v
	}()

	time.Sleep(50 * time.Millisecond)
	rb.Push("late")

	select {
	case v := <-done:
		if v != "late" {
			t.Fatalf("got %q want late", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Pop did not unblock after Push")
	}
}

func TestClose_UnblocksPop(t *testing.T) {
	rb := New(2)
	done := make(chan bool)
	go func() {
		_, ok := rb.Pop()
		done <- ok
	}()

	time.Sleep(50 * time.Millisecond)
	rb.Close()

	select {
	case ok := <-done:
		if ok {
			t.Fatal("Pop should return ok=false after Close with no items")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Pop did not unblock after Close")
	}
}

func TestPush_ManyItems_NoRace(t *testing.T) {
	rb := New(4)
	for i := 0; i < 100; i++ {
		rb.Push(strconv.Itoa(i))
	}
	if rb.Dropped() != 96 {
		t.Fatalf("dropped = %d, want 96", rb.Dropped())
	}
}
