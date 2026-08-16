"""Tests for the parts that are ours: parameter parsing and text formatting.

The HTTP layer belongs to the daemon and is covered by its Go tests, so it is
stubbed here.
"""

from datetime import datetime, timezone

import pytest

from focal_log_mcp import server


@pytest.fixture
def api(monkeypatch):
    """Stub _get, recording the calls so parameter mapping can be asserted."""
    calls = []
    responses = {}

    def fake_get(path, params=None):
        calls.append((path, {k: v for k, v in (params or {}).items() if v is not None}))
        return responses[path]

    monkeypatch.setattr(server, "_get", fake_get)
    return type("API", (), {"calls": calls, "responses": responses})


def test_parse_since_accepts_durations():
    now = datetime.now(timezone.utc).timestamp() * 1000
    assert now - server._parse_since("2h") == pytest.approx(2 * 3600 * 1000, abs=5000)
    assert now - server._parse_since("30s") == pytest.approx(30 * 1000, abs=5000)
    assert now - server._parse_since("1d") == pytest.approx(86400 * 1000, abs=5000)


def test_parse_since_accepts_iso_and_assumes_utc():
    assert server._parse_since("2026-08-16T10:00:00Z") == 1786874400000
    assert server._parse_since("2026-08-16T10:00:00") == 1786874400000


def test_parse_since_empty_means_no_bound():
    assert server._parse_since(None) is None
    assert server._parse_since("") is None


def test_parse_since_rejects_nonsense():
    with pytest.raises(server.DaemonError):
        server._parse_since("yesterday")


def test_truncate_marks_what_it_cut():
    body = "x" * (server.MAX_BODY_CHARS + 50)
    out = server._truncate(body)
    assert len(out) < len(body)
    assert "truncated" in out
    assert server._truncate("short") == "short"


def test_list_clusters_maps_arguments_to_query(api):
    api.responses["/api/clusters"] = {"clusters": [], "dropped": {}}

    server.list_clusters(source="api", contains="timeout", errors_only=True, min_count=2, limit=5)

    _, params = api.calls[0]
    assert params == {
        "source": "api",
        "contains": "timeout",
        "level": "error",
        "min_count": 2,
        "limit": 5,
    }


def test_list_clusters_omits_level_when_not_errors_only(api):
    api.responses["/api/clusters"] = {"clusters": [], "dropped": {}}

    server.list_clusters()

    _, params = api.calls[0]
    assert "level" not in params


def test_list_clusters_renders_a_readable_table(api):
    api.responses["/api/clusters"] = {
        "clusters": [
            {
                "source": "api",
                "clusterId": 1,
                "template": "<*> ERROR upstream timeout",
                "count": 3,
                "first": 1786874400000,
                "last": 1786874460000,
            }
        ],
        "dropped": {"api": 7},
    }

    out = server.list_clusters()

    assert "1 clusters, 7 records dropped" in out
    # The key doubles as the arguments for get_records.
    assert "x3      api#1  <*> ERROR upstream timeout" in out


def test_get_records_reads_oldest_first(api):
    api.responses["/api/clusters"] = {
        "clusters": [
            {
                "source": "api",
                "clusterId": 1,
                "template": "<*> ERROR boom",
                "count": 2,
                "first": 1786874400000,
                "last": 1786874460000,
            }
        ],
        "dropped": {},
    }
    api.responses["/api/records"] = {
        "records": [
            {"body": "second", "at": 1786874460000},
            {"body": "first", "at": 1786874400000},
        ]
    }

    out = server.get_records("api", 1)

    assert "window:   2026-08-16T10:00:00Z .. 2026-08-16T10:01:00Z" in out
    assert out.index("  first") < out.index("  second")


def test_get_records_explains_an_unknown_cluster(api):
    api.responses["/api/clusters"] = {"clusters": [], "dropped": {}}
    api.responses["/api/records"] = {"records": []}

    assert "no cluster 99" in server.get_records("api", 99)


def test_search_indents_continuation_lines(api):
    api.responses["/api/search"] = {
        "matches": [
            {
                "source": "api",
                "clusterId": 2,
                "body": "FATAL boom\n  at db.Connect()",
                "at": 1786874400000,
            }
        ]
    }

    out = server.search("boom")

    assert "2026-08-16T10:00:00Z api#2  FATAL boom" in out
    assert "    at db.Connect()" in out


def test_tools_report_an_unreachable_daemon_as_text(monkeypatch):
    def unreachable(path, params=None):
        raise server.DaemonError("focal-log daemon not reachable at http://x")

    monkeypatch.setattr(server, "_get", unreachable)

    # A message the model can act on beats an exception it only sees as a crash.
    for out in (server.sources(), server.list_clusters(), server.search("x")):
        assert "not reachable" in out
