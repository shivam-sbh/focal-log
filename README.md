# focal-log

Local log analyzer for developers running several services at once. It tails
your log files and every Docker container, collapses repetitive lines into
templates, and shows you the handful of distinct things that actually happened
instead of the firehose.

No cloud, no agent to install, no per-GB bill.

## The problem

You have five services running locally. Something broke. The answer is in one
line somewhere across five terminal tabs, and that line scrolled past twenty
seconds ago underneath four hundred identical health checks.

Hosted log platforms solve this for production and are wildly overbuilt for
`localhost`. focal-log solves the local case: one binary, one SQLite file, one
page in the browser.

## What it looks like

Ten thousand lines become a list you can read:

```
×412  api               <*> INFO GET <*> 200
×38   worker            <*> INFO job <*> complete
×3    api               <*> ERROR upstream timeout
×1    postgres          <*> FATAL database "orders" does not exist
```

`<*>` is a wildcard the clustering filled in. The 412 health checks stopped
hiding the one FATAL.

## Install

Requires Go 1.26 or newer.

```sh
go install github.com/shivam-sbh/focal-log/cmd/focal-log@latest
```

Or from a clone:

```sh
go build -o focal-log ./cmd/focal-log
```

## Quick start

```sh
cp focal-log.example.yaml focal-log.yaml   # edit the paths
focal-log
```

Then open <http://127.0.0.1:9700>.

Docker containers need no configuration at all. If you only care about
containers, skip the config file entirely:

```sh
focal-log -config /dev/null
```

## Configuration

`focal-log.yaml` lists log files to tail. That is the whole schema:

```yaml
services:
  - name: api
    path: /Users/you/code/api/logs/dev.log
  - name: worker
    path: /Users/you/code/worker/logs/dev.log
```

Point your logger at a file — usually a one-line change — and focal-log works
the same whether you started the service from a terminal, an IDE, or a
debugger. Nothing wraps your process, so nothing interferes with it.

### Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-config` | `focal-log.yaml` | Config file path |
| `-db` | `focal-log.db` | SQLite database path |
| `-http` | `127.0.0.1:9700` | Dashboard address; empty disables it |
| `-no-docker` | `false` | Skip Docker discovery |
| `-quiet` | `false` | Don't print cluster updates to stdout |
| `-threshold` | `0.7` | Cluster similarity, 0–1. Lower merges more aggressively |
| `-buffer-size` | `10000` | Per-source ring buffer capacity, in records |
| `-idle-flush` | `500ms` | How long to hold a record waiting for continuation lines |

## The dashboard

Deliberately plain: a dark monospace page, one row per cluster, served from the
binary itself. There is no build step and no `node_modules`.

- Click a row to expand the raw log records behind it.
- Filter by text, or narrow to one source.
- Pause live updates when you want to read something without it moving.
- A dropped-line counter, so backpressure is visible rather than silent.

**Copy for your AI agent.** Every row has a copy button that produces a block
built for pasting into a chat, in plain ASCII so nothing garbles:

```
[focal-log] api cluster 1 - 3 events
template: <*> ERROR upstream timeout at proxy.Forward()
window:   2026-07-29T12:00:09.000Z .. 2026-07-29T12:04:11.000Z

samples:
  2026-07-29T12:00:09 ERROR upstream timeout
    at proxy.Forward()
    at server.Handle()
```

`copy all` in the header does the same for the whole filtered list.

## Use it from a coding agent

`mcp/` is an MCP server that hands the same information to an agent directly, so
you stop copying blocks out of the browser. It asks the running daemon over
HTTP; it never touches the database.

| Tool | What it answers |
| --- | --- |
| `sources` | Which services are being collected |
| `list_clusters` | What happened, one line per distinct event |
| `get_records` | The raw lines behind one cluster |
| `search` | Which lines mention this id or value |

The repository ships a `.mcp.json`, so opening this repo in Claude Code offers
the server once the daemon is running. Anything else can launch it with:

```sh
uv run --directory mcp --no-editable focal-log-mcp
```

Then ask "any errors in the api service in the last 10 minutes?" and it will
call `list_clusters(source="api", since="10m", errors_only=True)`.

`errors_only` is a text match on error/fatal/panic/exception/traceback, because
focal-log never parses a severity field. See [mcp/README.md](mcp/README.md).

## API

The dashboard and the MCP server share one read-only JSON API:

| Endpoint | Parameters |
| --- | --- |
| `/api/sources` | — |
| `/api/clusters` | `source`, `since` (epoch ms), `contains`, `level=error`, `min_count`, `limit` |
| `/api/records` | `source`, `cluster` (both required), `limit` |
| `/api/search` | `q` (required), `since`, `limit` |

## How it works

Each source gets its own independent pipeline:

```
file tail ─┐
           ├─→ multiline stitch → ring buffer → Drain clustering → SQLite → dashboard
docker api ─┘
```

**Ingestion.** Files are tailed by polling from the end, reopening on
truncation. Containers are read over the Docker Engine API rather than by
tailing container log files, because on macOS and Windows those files live
inside a VM the host cannot see.

**Multiline stitching** runs before anything else sees a line. A record starts
at a leading timestamp; everything after it, like an indented stack trace, is
part of the same record. An idle timer flushes the last record so a quiet log
doesn't hold one hostage. Without this, one stack trace fragments into fifteen
useless clusters.

**The ring buffer** is fixed size and drops the oldest record when full. A log
tool must never block the program it is watching, and it must never pretend it
kept everything: the dropped count is surfaced in the UI.

**Drain** is a simplified version of the log template mining algorithm. Tokens
containing digits are masked, records are bucketed by token count, and a new
record either merges into a similar existing template — widening the differing
positions to `<*>` — or starts a new cluster. Each source gets its own template
set, since mixing services corrupts templates.

**Storage** is one SQLite file in WAL mode, so the daemon writes while the
dashboard reads.

## Design decisions

A few choices worth explaining, since the obvious alternatives are tempting:

- **Tail files, don't wrap commands.** Wrapping (`focal-log -- npm start`) reads
  better in a demo but breaks the moment you launch from an IDE or attach a
  debugger. Tailing a file works everywhere and interferes with nothing.
- **Speak the Docker Engine API directly.** The official client pulls in around
  fifty modules for TLS, remote hosts and the full API surface. This tool needs
  three endpoints on a local unix socket, including a hand-written demux for
  Docker's multiplexed stream framing. Zero dependencies.
- **Reconnect to the event stream.** Docker's `/events` connection ends on any
  hiccup. Treating that as a clean exit leaves the daemon running but
  permanently blind to new containers — which looks exactly like "nothing
  started". It resubscribes, resumes from the last event timestamp, and
  deduplicates so a replayed event doesn't attach a container twice.
- **In-process channels, not a message queue.** gRPC or NATS between stages
  would be architecture theatre for a single-machine tool that promises
  zero configuration.
- **Drop oldest, and say so.** Silent loss is worse than visible loss.
- **Embed the UI.** A React build step would undo the "one binary" property for
  a page that is a list, a filter and a copy button.

## Limitations

Known and deliberate, rather than discovered later:

- Container logs are followed with `tail=0`, so the first line or two of a
  just-started container can be missed. Live following was chosen over
  replaying backlog.
- No retention policy yet: the database grows without bound.
- The Drain implementation buckets by token count and scores similarity; it is
  not the original algorithm's fixed-depth prefix tree, and the template set is
  not yet pruned, so memory grows with the number of distinct templates.
- File tailing polls every 200ms and handles truncation, but not inode-swap
  rotation.
- The dashboard polls every two seconds rather than streaming.
- Severity is never parsed, so filtering for errors is a substring match on the
  template. It misses custom wording and can catch a line like `error_count=0`.
- `/api/search` is an unindexed scan over every stored record, so it slows down
  as the database grows.

## Development

```sh
go test ./... -race
go vet ./...
gofmt -l .
```

Layout:

```
cmd/focal-log        daemon entry point
internal/tail        file tailing
internal/source/docker   Docker Engine API client and stream demux
internal/stitch      multiline record assembly
internal/ringbuffer  bounded buffer with drop-oldest backpressure
internal/drain       log template mining
internal/pipeline    per-source wiring of the stages
internal/store       SQLite persistence
internal/server      JSON API and embedded dashboard
mcp                  MCP server for coding agents (Python)
```

The Python side has its own checks:

```sh
uv sync --directory mcp
uv run --directory mcp pytest
```

## License

MIT. See [LICENSE](LICENSE).
