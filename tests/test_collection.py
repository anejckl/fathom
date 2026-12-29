"""Every container is read, gaps are visible, and restarts resume where they stopped."""
import asyncio, sys, threading, time, types

import pytest

import auth
import database as db
import sources.events as events
import sources.logs as logs_mod


@pytest.fixture(autouse=True)
def clean():
    logs_mod._rate_buckets.clear()
    logs_mod._skipped.clear()


def fake_docker(monkeypatch, logs):
    container = types.SimpleNamespace(logs=logs, reload=lambda: None, status="exited", attrs={"Config": {"Tty": False}, "Created": "2020-01-01T00:00:00.123456789Z"})
    client = types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda n: container))
    monkeypatch.setitem(sys.modules, "docker", types.SimpleNamespace(DockerClient=lambda **k: client))


def test_more_containers_than_default_threads_are_all_read(tmp_db, monkeypatch):
    n, release, seen = 60, threading.Event(), set()

    def logs(**kw):
        yield b"2026-12-26T10:00:00.000000000Z hello"
        release.wait(10)

    fake_docker(monkeypatch, logs)

    async def run():
        tasks = [asyncio.create_task(logs_mod.tail_container(
            f"c{i}", "", None, lambda *a: seen.add(a[1]), threading.Event())) for i in range(n)]
        deadline = time.time() + 5
        while len(seen) < n and time.time() < deadline:
            await asyncio.sleep(0.05)
        release.set()
        await asyncio.gather(*tasks)

    asyncio.run(run())
    assert len(seen) == n


def test_resumes_after_last_stored_line_ignoring_events(tmp_db, monkeypatch):
    calls = []
    fake_docker(monkeypatch, lambda **kw: calls.append(kw) or iter(()))
    db.insert_log(1000, "web", "", None, "info", "a line", None, "stdout")
    db.insert_log(2000, "web", "", None, "info", "Container start: web", None, "event")
    asyncio.run(logs_mod.tail_container("web", "", None, None, threading.Event()))
    asyncio.run(logs_mod.tail_container("new", "", None, None, threading.Event()))
    assert calls[0]["since"] == 1000
    assert "since" not in calls[1] and calls[1]["tail"] == 100


def test_skipped_lines_leave_a_notice(tmp_db, monkeypatch):
    monkeypatch.setattr(logs_mod, "RATE_LIMIT", 2)
    lines = [f"2026-12-26T10:00:{s:02d}Z line {s}".encode() for s in range(5)] + [b"2026-12-26T10:02:00Z later"]
    got = []
    logs_mod._consume(iter(lines), "web", "", None, lambda *a: got.append(a[5]))
    assert got == ["line 0", "line 1", "[fathom] 3 lines not stored (limit is 2 per minute)", "later"]


def test_restart_event_reaches_the_main_loop(monkeypatch):
    event = {"Action": "start", "time": 1, "Actor": {"Attributes": {"name": "web"}}}
    monkeypatch.setattr(events, "DockerClient", lambda **k: types.SimpleNamespace(
        events=lambda **kw: [event], containers=types.SimpleNamespace(list=lambda **k: [])))
    started = []

    async def on_start(name):
        started.append(name)

    async def run():
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, events._stream_events, loop, lambda *a: None, on_start, None)
        await asyncio.sleep(0.05)

    asyncio.run(run())
    assert started == ["web"]


@pytest.mark.parametrize("line,level", [
    ('level=warning msg="error: 401"', "warning"),
    ('ts=1 level=info error=null', "info"),
    ('level=fatal msg="x"', "error"),
    ("plain error text", "error"),
])
def test_declared_level_beats_keywords(line, level):
    assert logs_mod._detect_level(line) == level


def test_query_combines_with_filters_and_survives_operators(client):
    rows = client.get("/api/logs", params={"q": "connection", "container": "redis-1", "level": "error"}).json()
    assert [r["line"] for r in rows] == ["connection Error: refused"]
    for q in ('"', "a AND", "NEAR(", "* :", "it's"):
        assert client.get("/api/logs", params={"q": q}).status_code == 200


def test_read_token_reads_but_cannot_write(client, monkeypatch):
    monkeypatch.setattr(auth, "AUTH_DISABLED", False)
    monkeypatch.setattr(auth, "_READ_TOKEN", "t0ken")
    good = {"Authorization": "Bearer t0ken"}
    ask = lambda method, headers: client.request(method, "/api/filters", headers=headers, json={"pattern": "x"}, follow_redirects=False).status_code
    assert ask("GET", good) == 200
    assert ask("POST", good) == 302
    assert ask("GET", {"Authorization": "Bearer wrong"}) == 302
    assert ask("GET", {}) == 302
    monkeypatch.setattr(auth, "_READ_TOKEN", "")
    assert ask("GET", {"Authorization": "Bearer "}) == 302
