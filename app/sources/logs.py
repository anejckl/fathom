import asyncio, json, re, time, logging
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from database import get_filters, last_log_ts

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

def _parse_json(line: str) -> tuple[str, str]:
    """Returns (level, parsed_msg). Falls back to (detected_level, '')."""
    try:
        obj = json.loads(line)
        if not isinstance(obj, dict):
            return _detect_level(line), ""
        msg   = obj.get("msg") or obj.get("message") or obj.get("MESSAGE") or ""
        level = (obj.get("level") or obj.get("severity") or obj.get("lvl") or "").lower()
        if level not in ("error", "warning", "warn", "info", "debug", "critical", "fatal"):
            level = _detect_level(msg or line)
        elif level in ("warn",):
            level = "warning"
        elif level in ("critical", "fatal"):
            level = "error"
        return level, str(msg)
    except (json.JSONDecodeError, ValueError):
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

async def tail_container(container_name: str, image: str, project: str, insert_fn, stop_event: asyncio.Event):
    import docker
    loop = asyncio.get_event_loop()
    log.info("Deckhand tailing: %s", container_name)
    try:
        client = docker.DockerClient(base_url="unix://var/run/docker.sock")
        container = client.containers.get(container_name)
        # continue after the last stored line instead of storing the newest 100 again
        last = last_log_ts(container_name)
        start = {"since": last + 1, "tail": 2000} if last else {"tail": 100}
        log_gen = container.logs(stream=True, follow=True, timestamps=True, **start)
        await loop.run_in_executor(TAIL_POOL, _consume, log_gen, container_name, image, project, insert_fn, stop_event)
    except Exception as e:
        log.warning("Deckhand lost %s: %s", container_name, e)

def _consume(log_gen, container_name, image, project, insert_fn, stop_event):
    filters = _load_filters()
    filters_ts = time.time()
    for raw in log_gen:
        if stop_event.is_set():
            break
        if time.time() - filters_ts > 30:
            filters = _load_filters()
            filters_ts = time.time()
        try:
            raw_str = raw.decode("utf-8", errors="replace").strip()
        except Exception:
            continue
        if not raw_str:
            continue
        ts = int(time.time())
        line = raw_str
        # Docker timestamps=True format: "2024-01-01T00:00:00.000000000Z <content>"
        if raw_str[0].isdigit():
            parts = raw_str.split(" ", 1)
            if len(parts) == 2 and parts[1].strip():
                line = parts[1].strip()
                try:
                    from datetime import datetime, timezone
                    dt = datetime.fromisoformat(parts[0].replace("Z", "+00:00"))
                    ts = int(dt.timestamp())
                except Exception:
                    pass
            else:
                # empty line after timestamp — skip
                continue
        if not line:
            continue
        if _is_muted(line, container_name, filters):
            continue
        notice = _skipped_notice(container_name, ts)
        if notice:
            insert_fn(ts, container_name, image, project, "warning", notice, notice, "event")
        if not _rate_ok(container_name, ts):
            _note_skipped(container_name, ts)
            continue
        level, parsed_msg = _parse_json(line)
        insert_fn(ts, container_name, image, project, level, line, parsed_msg or None, "stdout")
