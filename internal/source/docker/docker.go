// Package docker streams logs from local Docker containers over the Engine
// API unix socket. Containers are discovered automatically and need no
// configuration; the API is used rather than tailing container log files
// because on macOS and Windows those files live inside a VM the host can't
// see.
//
// The Engine API is spoken directly over the socket instead of via the
// official client library, which pulls in ~50 modules for features (TLS,
// remote hosts, the full API surface) a local-only tool never uses.
package docker

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Source is one container's log stream. Lines is closed when the container
// stops or the context is cancelled, which lets a consumer treat container
// death as a normal end-of-stream.
type Source struct {
	Name  string
	Lines <-chan string
}

type Client struct {
	http *http.Client
	base string
	// eventDelay is how long to wait before resubscribing to the event
	// stream, a field rather than a constant so tests needn't sleep.
	eventDelay time.Duration
}

// New returns a Client talking to the local Docker daemon.
func New() *Client {
	socket := socketPath()
	return &Client{
		base:       "http://docker",
		eventDelay: time.Second,
		http: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", socket)
				},
			},
		},
	}
}

// socketPath resolves the daemon socket, honouring a unix:// DOCKER_HOST and
// falling back to the Docker Desktop per-user socket before the system one.
func socketPath() string {
	if host := os.Getenv("DOCKER_HOST"); strings.HasPrefix(host, "unix://") {
		return strings.TrimPrefix(host, "unix://")
	}
	if home, err := os.UserHomeDir(); err == nil {
		desktop := filepath.Join(home, ".docker", "run", "docker.sock")
		if _, err := os.Stat(desktop); err == nil {
			return desktop
		}
	}
	return "/var/run/docker.sock"
}

// Ping reports whether the daemon is reachable, so callers can degrade to
// file sources instead of failing outright when Docker isn't running.
func (c *Client) Ping(ctx context.Context) error {
	resp, err := c.get(ctx, "/_ping", nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

type container struct {
	ID    string
	Names []string
	tty   bool
}

func (ct container) name() string {
	if len(ct.Names) > 0 {
		return strings.TrimPrefix(ct.Names[0], "/")
	}
	if len(ct.ID) > 12 {
		return ct.ID[:12]
	}
	return ct.ID
}

// Watch emits a Source for every running container, then for each container
// that starts later, until ctx is cancelled. It closes sources on return.
func (c *Client) Watch(ctx context.Context, sources chan<- Source) error {
	defer close(sources)

	// Containers are tracked so that a resubscribe replaying an event, or a
	// container appearing in both the initial list and the stream, doesn't
	// get attached twice.
	attached := make(map[string]bool)

	running, err := c.list(ctx)
	if err != nil {
		return err
	}
	for _, ct := range running {
		if err := c.emit(ctx, ct, sources, attached); err != nil {
			return err
		}
	}

	// The event stream ends on any daemon hiccup. Resubscribing matters more
	// than it looks: without it the daemon keeps running but silently stops
	// discovering containers, which looks identical to "nothing started".
	since := time.Now()
	for ctx.Err() == nil {
		last, err := c.events(ctx, since, sources, attached)
		if !last.IsZero() {
			since = last
		}
		if err != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "docker: event stream: %v; reconnecting\n", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(c.eventDelay):
		}
	}
	return nil
}

// events subscribes to container start events until the stream ends. It
// returns the timestamp of the last event seen, so a resubscribe resumes from
// there instead of missing containers started while disconnected.
func (c *Client) events(ctx context.Context, since time.Time, sources chan<- Source, attached map[string]bool) (time.Time, error) {
	resp, err := c.get(ctx, "/events", url.Values{
		"since":   {fmt.Sprintf("%d.%09d", since.Unix(), since.Nanosecond())},
		"filters": {`{"type":["container"],"event":["start"]}`},
	})
	if err != nil {
		return time.Time{}, err
	}
	defer resp.Body.Close()

	var last time.Time
	decoder := json.NewDecoder(resp.Body)
	for {
		var event struct {
			ID       string `json:"id"`
			TimeNano int64  `json:"timeNano"`
			Actor    struct {
				ID         string            `json:"ID"`
				Attributes map[string]string `json:"Attributes"`
			} `json:"Actor"`
		}
		if err := decoder.Decode(&event); err != nil {
			if ctx.Err() != nil {
				return last, nil
			}
			if err == io.EOF {
				return last, io.EOF
			}
			return last, fmt.Errorf("docker: decode event: %w", err)
		}
		if event.TimeNano > 0 {
			last = time.Unix(0, event.TimeNano)
		}

		// Current API versions carry the container ID in Actor.ID; older ones
		// put it at the top level.
		id := event.Actor.ID
		if id == "" {
			id = event.ID
		}
		if id == "" {
			continue
		}
		ct := container{ID: id}
		if name := event.Actor.Attributes["name"]; name != "" {
			ct.Names = []string{name}
		}
		if err := c.emit(ctx, ct, sources, attached); err != nil {
			return last, err
		}
	}
}

// emit resolves the container's TTY mode, starts streaming its logs, and
// hands the resulting Source to the caller.
func (c *Client) emit(ctx context.Context, ct container, sources chan<- Source, attached map[string]bool) error {
	if attached[ct.ID] {
		return nil
	}
	tty, err := c.inspectTTY(ctx, ct.ID)
	if err != nil {
		// Container may have died between discovery and inspection; skip it
		// rather than tearing down the whole watch, but say so, because a
		// silent skip here is what hid this bug before.
		fmt.Fprintf(os.Stderr, "docker: skipping container %s: %v\n", ct.name(), err)
		return nil
	}
	ct.tty = tty
	attached[ct.ID] = true

	lines := make(chan string)
	go c.stream(ctx, ct, lines)

	select {
	case sources <- Source{Name: ct.name(), Lines: lines}:
		return nil
	case <-ctx.Done():
		return nil
	}
}

func (c *Client) list(ctx context.Context) ([]container, error) {
	resp, err := c.get(ctx, "/containers/json", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var out []container
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("docker: decode container list: %w", err)
	}
	return out, nil
}

func (c *Client) inspectTTY(ctx context.Context, id string) (bool, error) {
	resp, err := c.get(ctx, "/containers/"+id+"/json", nil)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	var info struct {
		Config struct {
			Tty bool `json:"Tty"`
		} `json:"Config"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return false, fmt.Errorf("docker: decode inspect: %w", err)
	}
	return info.Config.Tty, nil
}

// stream follows one container's logs, sending complete lines and closing
// lines when the stream ends (container stopped) or ctx is cancelled.
func (c *Client) stream(ctx context.Context, ct container, lines chan<- string) {
	defer close(lines)

	resp, err := c.get(ctx, "/containers/"+ct.ID+"/logs", url.Values{
		"stdout":     {"1"},
		"stderr":     {"1"},
		"follow":     {"1"},
		"timestamps": {"1"},
		"tail":       {"0"},
	})
	if err != nil {
		if ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "docker: log stream for %s ended: %v\n", ct.name(), err)
		}
		return
	}
	defer resp.Body.Close()

	if ct.tty {
		// TTY containers emit a raw stream with no framing.
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if !send(ctx, lines, scanner.Text()) {
				return
			}
		}
		return
	}
	demux(ctx, resp.Body, lines)
}

// demux reads Docker's multiplexed stream format, where each frame is an
// 8-byte header (stream type, 3 reserved bytes, then a big-endian payload
// length) followed by the payload. Payloads don't align to line boundaries,
// so partial lines are carried across frames.
func demux(ctx context.Context, r io.Reader, lines chan<- string) {
	var header [8]byte
	var partial string

	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if partial != "" {
				send(ctx, lines, partial)
			}
			return
		}
		payload := make([]byte, binary.BigEndian.Uint32(header[4:8]))
		if _, err := io.ReadFull(r, payload); err != nil {
			return
		}

		chunk := partial + string(payload)
		for {
			idx := strings.IndexByte(chunk, '\n')
			if idx < 0 {
				break
			}
			if !send(ctx, lines, strings.TrimRight(chunk[:idx], "\r")) {
				return
			}
			chunk = chunk[idx+1:]
		}
		partial = chunk
	}
}

func send(ctx context.Context, lines chan<- string, line string) bool {
	select {
	case lines <- line:
		return true
	case <-ctx.Done():
		return false
	}
}

func (c *Client) get(ctx context.Context, path string, query url.Values) (*http.Response, error) {
	u := c.base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("docker: request %s: %w", path, err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("docker: %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("docker: %s: unexpected status %s", path, resp.Status)
	}
	return resp, nil
}
