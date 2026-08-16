# focal-log-mcp

An MCP server that hands focal-log's clustered logs to a coding agent, so it can
answer "what is my app doing right now?" without you copying anything out of the
dashboard.

It talks to the running daemon over HTTP. It never opens `focal-log.db` — the
schema is private to the Go side, `/api` is the contract.

## Tools

| Tool | What it answers |
| --- | --- |
| `sources` | Which services are being collected |
| `list_clusters` | What happened, one line per distinct event |
| `get_records` | The raw lines behind one cluster |
| `search` | Which lines mention this id / value |

`list_clusters` takes `source`, `since` (`15m`, `2h`, `1d`, or ISO), `contains`,
`errors_only`, `min_count` and `limit`.

`errors_only` is a text match on error/fatal/panic/exception/traceback. focal-log
does not parse a severity field, so it can miss custom wording and can catch a
benign line like `error_count=0`.

## Use it from Claude Code

The repository root has a `.mcp.json`, so opening this repo in Claude Code is
enough — approve the server when prompted. Start the daemon first:

```sh
focal-log
```

## Use it from another client

```sh
uv run --directory mcp --no-editable focal-log-mcp
```

`--no-editable` is deliberate: an editable install relies on a `.pth` file, and
some interpreters ignore those, which leaves the entry point unable to import
its own package. Installing for real copies the module in and always works.

Set `FOCAL_LOG_URL` if the daemon is not on `http://127.0.0.1:9700`.

## Development

```sh
uv sync
uv run pytest
```
