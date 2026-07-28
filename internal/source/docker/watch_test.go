package docker

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// fakeDaemon serves the three Engine API endpoints Watch uses. Each call to
// /events writes the events queued for that connection and then closes it,
// which is what a real daemon hiccup looks like to the client.
type fakeDaemon struct {
	running     []string
	eventBursts [][]string
	subscribes  atomic.Int32
}

func (f *fakeDaemon) start(t *testing.T) *Client {
	t.Helper()
	mux := http.NewServeMux()

	mux.HandleFunc("/containers/json", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "[")
		for i, id := range f.running {
			if i > 0 {
				fmt.Fprint(w, ",")
			}
			fmt.Fprintf(w, `{"Id":%q,"Names":["/%s"]}`, id, id)
		}
		fmt.Fprint(w, "]")
	})

	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		n := int(f.subscribes.Add(1)) - 1
		if n >= len(f.eventBursts) {
			// Later reconnects block until the test's context is cancelled.
			<-r.Context().Done()
			return
		}
		for _, id := range f.eventBursts[n] {
			fmt.Fprintf(w, `{"Type":"container","Action":"start","Actor":{"ID":%q,"Attributes":{"name":%q}},"timeNano":%d}`,
				id, id, time.Now().UnixNano())
			w.(http.Flusher).Flush()
		}
	})

	// Anything else is an inspect or a log stream: report a non-TTY container
	// with no output.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"Config":{"Tty":false}}`)
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	// Reconnect immediately so the tests don't sleep.
	return &Client{http: srv.Client(), base: srv.URL, eventDelay: time.Millisecond}
}

// collectNames reads source names until it has want of them or ctx expires.
func collectNames(t *testing.T, sources <-chan Source, want int) []string {
	t.Helper()
	var got []string
	deadline := time.After(5 * time.Second)
	for len(got) < want {
		select {
		case src, ok := <-sources:
			if !ok {
				return got
			}
			got = append(got, src.Name)
		case <-deadline:
			t.Fatalf("timed out with %d of %d sources: %v", len(got), want, got)
		}
	}
	return got
}

func TestWatch_AttachesContainersFromEvents(t *testing.T) {
	// Regression: modern /events payloads carry the container ID in Actor.ID
	// with no top-level id, so reading event.ID attached nothing at all.
	f := &fakeDaemon{running: []string{"existing"}, eventBursts: [][]string{{"started-later"}}}
	client := f.start(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sources := make(chan Source)
	go client.Watch(ctx, sources)

	got := collectNames(t, sources, 2)
	if len(got) != 2 || got[0] != "existing" || got[1] != "started-later" {
		t.Fatalf("sources = %v, want [existing started-later]", got)
	}
}

func TestWatch_ResubscribesAfterStreamEnds(t *testing.T) {
	// Regression: the event stream ending was treated as a clean shutdown, so
	// the daemon kept running but never discovered another container.
	f := &fakeDaemon{eventBursts: [][]string{{"first"}, {"second"}}}
	client := f.start(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sources := make(chan Source)
	go client.Watch(ctx, sources)

	got := collectNames(t, sources, 2)
	if len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Fatalf("sources = %v, want [first second] across a reconnect", got)
	}
	if n := f.subscribes.Load(); n < 2 {
		t.Fatalf("subscribed %d times, want at least 2", n)
	}
}

func TestWatch_DoesNotAttachTheSameContainerTwice(t *testing.T) {
	// A replayed event after reconnect, or a container present in both the
	// initial list and the stream, must not start two pipelines for it.
	f := &fakeDaemon{running: []string{"dup"}, eventBursts: [][]string{{"dup"}, {"fresh"}}}
	client := f.start(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sources := make(chan Source)
	go client.Watch(ctx, sources)

	got := collectNames(t, sources, 2)
	if len(got) != 2 || got[0] != "dup" || got[1] != "fresh" {
		t.Fatalf("sources = %v, want [dup fresh] with the replayed dup ignored", got)
	}
}
