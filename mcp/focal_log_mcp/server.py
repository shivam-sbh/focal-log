"""MCP tools over the focal-log daemon's HTTP API.

The daemon owns the SQLite file; this server only reads its JSON API, so the
schema stays private to the Go side. Every tool returns plain ASCII text in the
same shape as the dashboard's "copy for your AI agent" blocks, since the output
is read by a model rather than parsed.
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone

import httpx
from mcp.server import MCPServer

BASE_URL = os.environ.get("FOCAL_LOG_URL", "http://127.0.0.1:9700").rstrip("/")

# One log record can be a whole stack trace. Long ones are trimmed so a single
# noisy cluster cannot swamp the caller's context.
MAX_BODY_CHARS = 2000

server = MCPServer("focal-log", version="0.1.0")


class DaemonError(Exception):
    """The daemon could not be reached or refused the request."""


def _get(path: str, params: dict | None = None) -> dict:
    clean = {k: v for k, v in (params or {}).items() if v is not None}
    try:
        response = httpx.get(f"{BASE_URL}{path}", params=clean, timeout=10.0)
    except httpx.RequestError as err:
        raise DaemonError(
            f"focal-log daemon not reachable at {BASE_URL} ({err.__class__.__name__}). "
            "Start it with `focal-log`, or set FOCAL_LOG_URL."
        ) from err
    if response.status_code != 200:
        detail = response.json().get("error", response.text) if response.content else ""
        raise DaemonError(f"focal-log returned {response.status_code}: {detail}")
    return response.json()


_DURATION = re.compile(r"^(\d+)([smhd])$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}


def _parse_since(since: str | None) -> int | None:
    """Turn "15m" or an ISO 8601 timestamp into epoch milliseconds."""
    if not since:
        return None
    match = _DURATION.match(since.strip())
    if match:
        delta = timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})
        return int((datetime.now(timezone.utc) - delta).timestamp() * 1000)
    try:
        parsed = datetime.fromisoformat(since.replace("Z", "+00:00"))
    except ValueError as err:
        raise DaemonError(
            f"could not read since={since!r}; use a duration like '15m' or an ISO timestamp"
        ) from err
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def _stamp(ms: int) -> str:
    return (
        datetime.fromtimestamp(ms / 1000, timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _truncate(body: str) -> str:
    if len(body) <= MAX_BODY_CHARS:
        return body
    return body[:MAX_BODY_CHARS] + f"\n... [truncated, {len(body)} chars total]"


@server.tool()
def sources() -> str:
    """List the services focal-log is currently collecting logs from.

    Use this first to learn the source names that the other tools accept.
    """
    try:
        data = _get("/api/sources")
    except DaemonError as err:
        return str(err)

    rows = data.get("sources", [])
    if not rows:
        return "[focal-log] no sources yet. The daemon is running but nothing has logged."

    width = max(len(s["name"]) for s in rows)
    lines = [f"[focal-log] {len(rows)} source{'' if len(rows) == 1 else 's'}", ""]
    lines += [
        f"{s['name']:<{width}}  {s['clusters']:>4} clusters  last {_stamp(s['last'])}"
        for s in rows
    ]
    return "\n".join(lines)


@server.tool()
def list_clusters(
    source: str | None = None,
    since: str | None = None,
    contains: str | None = None,
    errors_only: bool = False,
    min_count: int | None = None,
    limit: int = 50,
) -> str:
    """Summarise what has happened in the logs, one line per distinct event.

    This is the cheap, high-signal view: thousands of log lines collapse into a
    handful of templates, where `<*>` is a wildcard the clustering filled in.
    Start here, then call get_records for the raw lines behind a cluster.

    Args:
        source: Limit to one service, as named by the sources tool.
        since: Duration like "15m", "2h", "1d", or an ISO timestamp.
        contains: Case-insensitive substring the template must contain.
        errors_only: Keep only templates that look like failures. focal-log
            never parses a severity field, so this is a text match on
            error/fatal/panic/exception/traceback and can miss custom wording.
        min_count: Drop templates seen fewer than this many times.
        limit: Maximum templates to return, newest activity first.
    """
    try:
        data = _get(
            "/api/clusters",
            {
                "source": source,
                "since": _parse_since(since),
                "contains": contains,
                "level": "error" if errors_only else None,
                "min_count": min_count,
                "limit": limit,
            },
        )
    except DaemonError as err:
        return str(err)

    rows = data.get("clusters", [])
    dropped = sum(data.get("dropped", {}).values())
    if not rows:
        return f"[focal-log] no clusters matched. {_now()}"

    keys = [f"{c['source']}#{c['clusterId']}" for c in rows]
    width = max(len(k) for k in keys)
    lines = [
        f"[focal-log] {len(rows)} clusters, {dropped} records dropped",
        _now(),
        "",
    ]
    lines += [
        f"x{str(c['count']):<6} {k:<{width}}  {c['template']}"
        for k, c in zip(keys, rows)
    ]
    return "\n".join(lines)


@server.tool()
def get_records(source: str, cluster_id: int, limit: int = 20) -> str:
    """Show the raw log lines behind one cluster, oldest first.

    Call list_clusters first; it reports each cluster as `source#cluster_id`.
    Multi-line records such as stack traces come back intact.

    Args:
        source: The service name.
        cluster_id: The cluster's numeric id within that source.
        limit: Maximum records to return, most recent ones chosen.
    """
    try:
        matched = [
            c
            for c in _get("/api/clusters", {"source": source}).get("clusters", [])
            if c["clusterId"] == cluster_id
        ]
        data = _get(
            "/api/records",
            {"source": source, "cluster": cluster_id, "limit": limit},
        )
    except DaemonError as err:
        return str(err)

    if not matched:
        return f"[focal-log] no cluster {cluster_id} in source {source!r}. Call list_clusters."

    c = matched[0]
    lines = [
        f"[focal-log] {c['source']} cluster {c['clusterId']} - {c['count']} events",
        f"template: {c['template']}",
        f"window:   {_stamp(c['first'])} .. {_stamp(c['last'])}",
    ]
    # The API returns newest first; oldest first reads like a log.
    records = list(reversed(data.get("records", [])))
    if records:
        lines += ["", "samples:"]
        for record in records:
            lines += ["  " + line for line in _truncate(record["body"]).split("\n")]
    return "\n".join(lines)


@server.tool()
def search(query: str, since: str | None = None, limit: int = 20) -> str:
    """Find raw log lines containing a substring, newest first.

    Use this for values the templates hide behind `<*>`, such as a request id
    or an order number. It is an unindexed scan, so prefer list_clusters when
    you only need to know what kind of thing happened.

    Args:
        query: Case-insensitive substring to look for in the log text.
        since: Duration like "15m", "2h", "1d", or an ISO timestamp.
        limit: Maximum matching lines to return.
    """
    try:
        data = _get("/api/search", {"q": query, "since": _parse_since(since), "limit": limit})
    except DaemonError as err:
        return str(err)

    matches = data.get("matches", [])
    if not matches:
        return f"[focal-log] no records contain {query!r}."

    lines = [f"[focal-log] {len(matches)} matches for {query!r}", ""]
    for m in matches:
        head, *rest = _truncate(m["body"]).split("\n")
        lines.append(f"{_stamp(m['at'])} {m['source']}#{m['clusterId']}  {head}")
        lines += ["  " + line for line in rest]
    return "\n".join(lines)


def main() -> None:
    server.run()


if __name__ == "__main__":
    main()
