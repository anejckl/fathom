"""Regressions fixed in v0.3.0: script injection, stalled tails, silent live view, unrelated search results."""
import asyncio, json, pathlib, re, shutil, subprocess, sys, threading, time, types

import pytest

import database as db
import sources.logs as logs_mod

INDEX = pathlib.Path(__file__).parent.parent / "templates" / "index.html"


@pytest.fixture(autouse=True)
def clean():
    logs_mod._rate_buckets.clear()
    logs_mod._skipped.clear()


# --- One odd line must not stop a container -----------------------------------

@pytest.mark.parametrize("line,level,msg", [
    ('{"level":30,"msg":"hi"}', "info", "hi"),
    ('{"level":40,"msg":"hi"}', "warning", "hi"),
    ('{"level":50,"msg":"hi"}', "error", "hi"),
    ('{"level":60,"msg":"hi"}', "error", "hi"),
    ('{"level":3,"msg":"disk error"}', "error", "disk error"),
    ('{"level":{"a":1},"msg":"hi"}', "info", "hi"),
    ('{"msg":{"a":1}}', "info", '{"a": 1}'),
    ('{"msg":["x"],"level":"error"}', "error", '["x"]'),
])
def test_json_with_unusual_types(line, level, msg):
    assert logs_mod._parse_json(line) == (level, msg)


def test_a_line_that_fails_is_skipped_and_the_rest_is_stored(tmp_db):
    got = []

    def insert(*a):
        if a[5] == "bad":
            raise RuntimeError("database is locked")
        got.append(a[5])

    lines = [f"2026-12-28T10:00:0{i}Z {t}".encode() for i, t in enumerate(["before", "bad", "after"])]
    logs_mod._consume(iter(lines), "web", "", None, insert)
    assert got == ["before", "after"]


class FakeContainer:
    """Like docker-py: `runs` holds one stream per logs() call, and the container stops after the last."""
    name = "web"

    def __init__(self, *runs, tty=False, created="2020-01-01T00:00:00.123456789Z", status="running"):
        self.runs, self.calls = list(runs), []
        self.attrs = {"Config": {"Tty": tty}, "Created": created}
        self.live_status = status

    def logs(self, **kw):
        self.calls.append(kw)
        run = self.runs.pop(0)
        if isinstance(run, Exception):
            raise run
        return iter(run)

    def reload(self):
        self.status = self.live_status if self.runs else "exited"


def run_tail(monkeypatch, container, stop=None):
    client = types.SimpleNamespace(containers=types.SimpleNamespace(get=lambda n: container))
    monkeypatch.setitem(sys.modules, "docker", types.SimpleNamespace(DockerClient=lambda **k: client))
    monkeypatch.setattr(logs_mod, "RETRY_DELAY", 0)
    asyncio.run(asyncio.wait_for(logs_mod.tail_container("web", "", None, db.insert_log, stop or threading.Event()), 5))
    return [r["line"] for r in reversed(db.get_logs(container="web"))]


def test_failed_connection_is_retried(tmp_db, monkeypatch):
    web = FakeContainer(ConnectionError("socket closed"), [b"2026-12-28T10:00:00Z back"])
    assert run_tail(monkeypatch, web) == ["back"]


def test_dropped_stream_resumes_without_losing_or_repeating_lines(tmp_db, monkeypatch):
    a, b, c = (f"2026-12-28T10:00:00.{i}Z {t}".encode() for i, t in enumerate(["same", "same", "last"]))
    web = FakeContainer([a], [a, b, c])  # breaks off inside a second that holds two equal lines
    assert run_tail(monkeypatch, web) == ["same", "same", "last"]
    assert len(web.calls) == 2


def test_removed_container_is_not_retried(tmp_db, monkeypatch):
    gone = Exception("no such container")
    gone.status_code = 404
    web = FakeContainer(gone, [b"2026-12-28T10:00:00Z never"])
    assert run_tail(monkeypatch, web) == []
    assert len(web.calls) == 1


def test_container_that_died_before_it_was_read_keeps_its_log(tmp_db, monkeypatch):
    stop = threading.Event()
    stop.set()
    assert run_tail(monkeypatch, FakeContainer([b"2026-12-28T10:00:00Z config error"]), stop) == ["config error"]


def test_only_an_old_unknown_container_is_capped(tmp_db, monkeypatch):
    from datetime import datetime, timezone
    old, new = FakeContainer([]), FakeContainer([], created=datetime.now(timezone.utc).isoformat())
    run_tail(monkeypatch, old)
    run_tail(monkeypatch, new)
    assert old.calls[0]["tail"] == 100
    assert "tail" not in new.calls[0]


def test_paused_container_is_not_given_up(tmp_db, monkeypatch):
    web = FakeContainer([], [b"2026-12-28T10:00:00Z after pause"], status="paused")
    assert run_tail(monkeypatch, web) == ["after pause"]


def test_skipped_lines_are_noted_when_the_container_dies(tmp_db, monkeypatch):
    monkeypatch.setattr(logs_mod, "RATE_LIMIT", 1)
    lines = [f"2026-12-28T10:00:0{i}Z line {i}".encode() for i in range(3)]
    assert run_tail(monkeypatch, FakeContainer(lines)) == [
        "line 0", "[fathom] 2 lines not stored (limit is 1 per minute)"]


def test_hung_docker_does_not_block_the_loop(tmp_db, monkeypatch):
    release = threading.Event()

    def hang(**k):
        release.wait(5)
        raise ConnectionError

    monkeypatch.setitem(sys.modules, "docker", types.SimpleNamespace(DockerClient=hang))

    async def run():
        task = asyncio.create_task(logs_mod.tail_container("web", "", None, None, threading.Event()))
        await asyncio.wait_for(asyncio.sleep(0.05), 1)
        assert not release.is_set() and not task.done()
        release.set()
        task.cancel()

    started = time.monotonic()
    asyncio.run(run())
    assert time.monotonic() - started < 3


def test_tty_bytes_are_joined_into_lines(tmp_db, monkeypatch):
    text = b"2026-12-28T10:00:00Z hello 42\r\n2026-12-28T10:00:01Z no newline"
    web = FakeContainer([bytes([b]) for b in text], tty=True)
    assert run_tail(monkeypatch, web) == ["hello 42", "no newline"]


@pytest.mark.parametrize("line", ['{"msg":"bad \\ud83d name"}', "[" * 200_000])
def test_unusual_lines_are_stored(tmp_db, line):
    logs_mod._consume(iter([b"2026-12-28T10:00:00Z " + line.encode()]), "web", "", None, db.insert_log)
    assert [r["line"] for r in db.get_logs()] == [line]


async def test_restart_while_the_loop_is_busy_keeps_one_tail_and_the_last_words(monkeypatch):
    import collector
    log, active = [], []

    async def tail(name, image, project, insert_fn, stop):
        active.append(name)
        assert len(active) == 1, "two tails at once"
        await stop.wait()
        await asyncio.sleep(0.05)
        log.append("last words")
        active.remove(name)

    monkeypatch.setattr(collector, "tail_container", tail)
    monkeypatch.setattr(collector, "_get_container_meta", lambda n: ("", None))
    monkeypatch.setattr(collector, "_tail_tasks", {})
    monkeypatch.setattr(collector, "_stop_events", {})
    await collector._start_tail("web")
    await asyncio.sleep(0.05)
    await collector._stop_tail("web")   # die and start handled back to back
    await collector._start_tail("web")
    await collector._start_tail("web")
    await asyncio.sleep(0.3)
    assert log == ["last words"] and active == ["web"]
    collector._tail_tasks["web"].cancel()


async def test_every_reconnect_lists_running_containers(monkeypatch):
    import sources.events as events
    started, naps = [], []
    client = types.SimpleNamespace(events=lambda **k: [], containers=types.SimpleNamespace(
        list=lambda **k: [types.SimpleNamespace(name="web")]))
    monkeypatch.setattr(events, "DockerClient", lambda **k: client)
    real_sleep = asyncio.sleep

    async def nap(seconds):
        naps.append(seconds)
        await real_sleep(0.01)
        if len(naps) == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(events.asyncio, "sleep", nap)

    async def on_start(name):
        started.append(name)

    with pytest.raises(asyncio.CancelledError):
        await events.collect_events(lambda *a: None, on_container_start=on_start)
    assert started == ["web", "web"] and naps == [5, 5]


# --- Live view ----------------------------------------------------------------

async def test_collected_line_reaches_the_live_stream(tmp_db, monkeypatch):
    import collector, main

    async def idle(*a):
        await asyncio.sleep(9999)

    monkeypatch.setattr(main, "start_collector", idle)
    monkeypatch.setattr(main, "run_alerter", idle)

    async def connected():
        return False

    async with main.lifespan(main.app):
        response = await main.stream(types.SimpleNamespace(is_disconnected=connected), None)
        body = response.body_iterator
        first = asyncio.ensure_future(body.__anext__())
        # the function the collector really uses, from a thread as in production
        await asyncio.to_thread(collector.insert_log, 1000, "web", "", None, "info", "live line", None, "stdout")
        event = json.loads((await asyncio.wait_for(first, 5)).removeprefix("data: "))
        await body.aclose()
    assert event["line"] == "live line"
    assert event["id"] == db.get_logs()[0]["id"]  # context needs the id


# --- Search -------------------------------------------------------------------

def search(client, q):
    r = client.get("/api/search", params={"q": q})
    assert r.status_code == 200
    return [row["line"] for row in r.json()]


@pytest.mark.parametrize("q", ["zebra", "redis zebra", "zebra errors", "no such words anywhere", "...", "\0", '"', "a:b", "NEAR("])
def test_no_match_means_no_results(client, q):
    assert search(client, q) == []


@pytest.mark.parametrize("q", ["192.168.1.50", "http://192.168.1.50:8080", "my-host", "refused-by: http", '"refused'])
def test_punctuation_is_searched_as_written(client, q):
    line = "refused-by: http://192.168.1.50:8080 (my-host)"
    db.insert_log(1, "web-1", "", None, "info", line, None, "stdout")
    db.insert_log(2, "web-1", "", None, "info", "50 of 192 done, 168 left, 1 failed", None, "stdout")
    found = search(client, q)
    assert line in found
    assert "50 of 192 done, 168 left, 1 failed" not in found


def test_filler_words_do_not_empty_the_result(client, monkeypatch):
    import main
    monkeypatch.setattr(main.db, "get_distinct_containers", lambda: ["docker-redis-1"])
    db.insert_log(1, "docker-redis-1", "", None, "info", "ready", None, "stdout")
    assert search(client, "show logs from redis") == ["ready"]


@pytest.mark.parametrize("q", ["stopped errors", "dropped errors", "running errors"])
def test_inflected_words_match_with_a_filter(client, q):
    line = f"worker {q.split()[0]} unexpectedly"
    db.insert_log(1, "web-1", "", None, "error", line, None, "stdout")
    assert line in search(client, q)


@pytest.mark.parametrize("answer,expect_rows", [
    ({}, False), ({"since_hours": None}, False), ({"search": "zebra"}, False), ({"level": "error"}, True),
    ({"since_hours": "0.001"}, False), ({"since_hours": "9999999"}, True),
])
def test_model_answer_is_used_only_when_it_says_something(client, monkeypatch, answer, expect_rows):
    import main
    monkeypatch.setattr(main, "nl_to_filter", lambda q: answer)
    assert bool(search(client, "tell about broken stuff")) is expect_rows


@pytest.mark.parametrize("url,status", [
    ("/api/search?q=last 99999999999999999999 minutes", 200),
    ("/api/logs?since=99999999999999999999", 422),
    ("/api/logs?limit=-1", 422),
    ("/api/context/99999999999999999999?container=web-1", 422),
])
def test_huge_numbers_are_not_server_errors(client, url, status):
    assert client.get(url).status_code == status


# --- Script injection ---------------------------------------------------------

@pytest.mark.skipif(not shutil.which("node"), reason="needs node")
def test_log_content_cannot_leave_its_attribute():
    script = INDEX.read_text(encoding="utf-8")
    parts = [re.search(rf"^function {name}\(.*?^}}|^function {name}\(.*?}}$", script, re.S | re.M).group()
             for name in ("esc", "renderEntry")]
    evil = """x" onmouseover="alert(1)" y='<img src=x onerror=alert(2)>"""
    event = {"id": 1, "timestamp": 1, "container": evil, "project": evil + "p", "level": "info", "line": evil}
    js = "\n".join(parts) + f"\nconsole.log(renderEntry({json.dumps(event)}))"
    html = subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True, encoding="utf-8").stdout

    from html.parser import HTMLParser
    seen, lines = [], []

    class Reader(HTMLParser):
        def handle_starttag(self, tag, attrs):
            seen.append((tag, {k for k, _ in attrs}))
            lines.extend(v for k, v in attrs if k in ("data-line", "data-container"))

    Reader().feed(html)
    assert all(tag in ("div", "span", "button") for tag, _ in seen)
    assert not any("onmouseover" in names for _, names in seen)
    assert lines == [evil, evil]
