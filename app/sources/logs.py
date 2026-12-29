import asyncio, json, re, time, logging
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from database import get_filters, last_log_ts, lines_at

log = logging.getLogger("fathom.deckhand")

ERROR_RE  = re.compile(r'\b(error|exception|critical|fatal|panic)\b', re.I)
WARN_RE   = re.compile(r'\b(warn|warning|deprecated)\b', re.I)

LOGFMT_LEVEL_RE = re.compile(r'\b(?:level|lvl|severity)="?(debug|info|warn|warning|error|critical|fatal|panic)\b', re.I)
_LEVELS = {"debug": "info", "info": "info", "warn": "warning", "warning": "warning"}

# Every followed container holds a thread for as long as it runs. asyncio's default pool is only
# cpu_count + 4 threads, so with more containers than that the rest were never read at all.
TAIL_POOL = ThreadPoolExecutor(max_workers=512, thread_name_prefix="tail")

import os as _os
_rate_buckets: dict[str, list] = defaultdict(list)
RATE_LIMIT = int(_os.getenv("RATE_LIMIT", "20"))

def _detect_level(line: str) -> str:
    m = LOGFMT_LEVEL_RE.search(line)
    if m: return _LEVELS.get(m.group(1).lower(), "error")
    if ERROR_RE.search(line): return "error"
    if WARN_RE.search(line):  return "warning"
    return "info"

def _json_level(value) -> str | None:
    """A declared level as Fathom stores it, or None if it is not one we know."""
    if isinstance(value, (int, float)):  # Pino and Bunyan: 30 info, 40 warn, 50 error, 60 fatal
        return None if value < 10 else "error" if value >= 50 else "warning" if value >= 40 else "info"
    level = str(value or "").lower()
    if level == "warn": return "warning"
    if level in ("critical", "fatal"): return "error"
    return level if level in ("error", "warning", "info", "debug") else None

def _parse_json(line: str) -> tuple[str, str]:
    """Returns (level, parsed_msg). Falls back to (detected_level, '')."""
    try:
        obj = json.loads(line)
        if not isinstance(obj, dict):
            return _detect_level(line), ""
        msg   = obj.get("msg") or obj.get("message") or obj.get("MESSAGE") or ""
        if not isinstance(msg, str):
            msg = json.dumps(msg, ensure_ascii=False)
        level = _json_level(obj.get("level") or obj.get("severity") or obj.get("lvl"))
        msg = msg.encode("utf-8", "replace").decode()  # half an emoji cannot be stored
        return level or _detect_level(msg or line), msg
    except (ValueError, RecursionError):
        return _detect_level(line), ""

def _rate_ok(container: str, now: float | None = None) -> bool:
    """`now` is the line's own timestamp, so a backlog is not mistaken for a burst."""
    now = time.time() if now is None else now
    bucket = _rate_buckets[container]
    _rate_buckets[container] = [t for t in bucket if now - t < 60]
    if len(_rate_buckets[container]) >= RATE_LIMIT:
        return False
    _rate_buckets[container].append(now)
    return True

# container -> [timestamp of the first skipped line, how many since]
_skipped: dict[str, list] = {}

def _note_skipped(container: str, ts: int) -> None:
    _skipped.setdefault(container, [ts, 0])[1] += 1

def _skipped_notice(container: str, ts: int) -> str | None:
    """At most one notice a minute, so a gap in the log is always visible."""
    entry = _skipped.get(container)
    if not entry or ts - entry[0] < 60:
        return None
    del _skipped[container]
    return f"[fathom] {entry[1]} lines not stored (limit is {RATE_LIMIT} per minute)"

def _load_filters():
    """Load filters from DB and pre-compile regex patterns."""
    filters = get_filters()
    for f in filters:
        if f["is_regex"]:
            try:
                f["_re"] = re.compile(f["pattern"], re.I)
            except re.error:
                f["_re"] = None
        else:
            f["_re"] = None
    return filters

def _is_muted(line: str, container: str, filters: list) -> bool:
    for f in filters:
        if f["container"] and f["container"] != container:
            continue
        if f["is_regex"]:
            compiled = f.get("_re")
            if compiled and compiled.search(line):
                return True
        else:
            if f["pattern"].lower() in line.lower():
                return True
    return False

def _join_tty(chunks):
    """With `tty: true` Docker sends single bytes instead of whole lines."""
    buf = bytearray()
    for chunk in chunks:
        buf += chunk
        if b"\n" in chunk:
            *lines, rest = bytes(buf).split(b"\n")
            yield from lines
            buf = bytearray(rest)
    if buf:
        yield bytes(buf)

RETRY_DELAY, MAX_RETRY_DELAY = 5, 30  # seconds, doubled after each quick failure

def _open_stream(container_name):
    """Blocking Docker and database calls, so it runs in a thread: a hung daemon must not freeze the web UI."""
    import docker
    client = docker.DockerClient(base_url="unix://var/run/docker.sock")
    container = client.containers.get(container_name)
    last = last_log_ts(container_name)
    if last:  # continue where the last tail stopped
        start, stored = {"since": last}, (last, Counter(lines_at(container_name, last)))
    else:     # a new container is read from its first line, an old one is not imported whole
        created = datetime.fromisoformat(container.attrs["Created"].replace("Z", "+00:00")).timestamp()
        start, stored = ({} if time.time() - created < 3600 else {"tail": 100}), None
    stream = container.logs(stream=True, follow=True, timestamps=True, **start)
    return container, stream, stored

async def tail_container(container_name: str, image: str, project: str, insert_fn, stop_event: asyncio.Event):
    loop = asyncio.get_event_loop()
    log.info("Deckhand tailing: %s", container_name)
    delay = RETRY_DELAY
    while True:  # read at least once, even if the container has died already: its log is still there
        started = time.monotonic()
        try:
            container, stream, stored = await loop.run_in_executor(TAIL_POOL, _open_stream, container_name)
            lines = _join_tty(stream) if container.attrs["Config"]["Tty"] else stream
            try:
                await loop.run_in_executor(TAIL_POOL, _consume, lines, container_name, image, project, insert_fn, stored)
            except asyncio.CancelledError:
                stream.close()  # or its thread would go on storing next to the new tail
                raise
            # docker-py ends the stream quietly when the connection drops, just as when the container stops
            await loop.run_in_executor(TAIL_POOL, container.reload)
            if stop_event.is_set() or container.status not in ("running", "paused"):
                return  # its next start event begins a new tail
            raise ConnectionError("log stream ended while the container is running")
        except Exception as e:
            if getattr(e, "status_code", None) == 404:
                log.info("Deckhand done, container is gone: %s", container_name)
                return
            if stop_event.is_set():
                log.warning("Deckhand lost %s as it stopped: %s", container_name, e)
                return
            if time.monotonic() - started > 60:
                delay = RETRY_DELAY
            log.warning("Deckhand lost %s: %s. Retrying in %ds", container_name, e, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_RETRY_DELAY)

def _consume(log_gen, container_name, image, project, insert_fn, stored=None):
    """`stored` is (second, Counter of its lines) where an earlier tail left off."""
    filters = _load_filters()
    filters_ts = time.time()
    for raw in log_gen:
        try:
            if time.time() - filters_ts > 30:
                filters = _load_filters()
                filters_ts = time.time()
            _store_line(raw, container_name, image, project, insert_fn, filters, stored)
        except Exception as e:
            # one line that cannot be read or stored must not end the whole tail
            log.warning("Skipped a line of %s: %s: %s", container_name, type(e).__name__, e)
    # the stream is over, so no later line will carry the notice
    if container_name in _skipped:
        ts = _skipped[container_name][0]
        notice = _skipped_notice(container_name, float("inf"))
        insert_fn(ts, container_name, image, project, "warning", notice, notice, "event")

def _store_line(raw, container_name, image, project, insert_fn, filters, stored=None):
    raw_str = raw.decode("utf-8", errors="replace").strip()
    if not raw_str:
        return
    ts = int(time.time())
    line = raw_str
    # Docker timestamps=True format: "2024-01-01T00:00:00.000000000Z <content>"
    if raw_str[0].isdigit():
        parts = raw_str.split(" ", 1)
        if len(parts) < 2 or not parts[1].strip():
            return  # empty line after timestamp
        line = parts[1].strip()
        try:
            ts = int(datetime.fromisoformat(parts[0].replace("Z", "+00:00")).timestamp())
        except Exception:
            pass
    if stored and ts == stored[0] and stored[1][line] > 0:
        stored[1][line] -= 1
        return
    if _is_muted(line, container_name, filters):
        return
    notice = _skipped_notice(container_name, ts)
    if notice:
        insert_fn(ts, container_name, image, project, "warning", notice, notice, "event")
    if not _rate_ok(container_name, ts):
        _note_skipped(container_name, ts)
        return
    level, parsed_msg = _parse_json(line)
    insert_fn(ts, container_name, image, project, level, line, parsed_msg or None, "stdout")
