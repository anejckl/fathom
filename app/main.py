import asyncio, json, logging, os, time
from contextlib import asynccontextmanager
from typing import Annotated
from fastapi import FastAPI, Request, Path, Query, Depends
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

import database as db
from collector import start_collector
from llm import nl_to_filter
from alerter import run_alerter
from database import conn
from auth import require_auth, check_credentials, make_session_cookie, AUTH_DISABLED, init_secret

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                    format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("fathom")

RETENTION_DAYS = int(os.getenv("RETENTION_DAYS", "30"))

# SSE broadcast queue
_subscribers: list[asyncio.Queue] = []

def _publish(entry):
    for q in list(_subscribers):
        try: q.put_nowait(entry)
        except asyncio.QueueFull: pass

def _broadcaster(loop):
    """Rows are stored from the tail threads, but asyncio queues may only be touched from the loop."""
    def broadcast(entry):
        if not _subscribers:
            return
        try: loop.call_soon_threadsafe(_publish, entry)
        except RuntimeError: pass  # loop already closed, shutting down
    return broadcast

@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db()
    init_secret(conn)
    db.on_insert = _broadcaster(asyncio.get_running_loop())
    collector_task = asyncio.create_task(start_collector())
    alerter_task   = asyncio.create_task(run_alerter(conn))
    sweep_task     = asyncio.create_task(_sweep_loop())
    yield
    db.on_insert = None
    collector_task.cancel()
    alerter_task.cancel()
    sweep_task.cancel()

async def _sweep_loop():
    while True:
        await asyncio.sleep(3600)
        db.sweep_old_logs(RETENTION_DAYS)
        log.info("Sweep: removed logs older than %d days", RETENTION_DAYS)


# Quick NL parser — handles time/level/keyword extraction without Ollama
import re as _re
_NL_STOPWORDS = frozenset({
    'what', 'which', 'when', 'how', 'did', 'does', 'show', 'me', 'find',
    'the', 'a', 'an', 'is', 'are', 'was', 'were', 'have', 'has', 'and',
    'or', 'in', 'on', 'at', 'for', 'to', 'do', 'get', 'any',
    'log', 'logs', 'line', 'lines', 'message', 'messages', 'from', 'with', 'all',
    'happen', 'happened', 'happening', 'there', 'since', 'past', 'minute', 'minutes',
})
_NL_TIME_WORDS = frozenset({
    'today', 'tonight', 'yesterday', 'hour', 'hours', 'night',
    'week', 'day', 'days', 'last', 'ago', 'recent', 'now',
})
import datetime as _dt
_NL_TIME_PHRASES = [
    (_re.compile(r'(\d{1,6})\s+minutes?\s+ago'),  'N_min_ago'),
    (_re.compile(r'(\d{1,6})\s+hours?\s+ago'),    'N_hr_ago'),
    (_re.compile(r'last\s+(\d{1,6})\s+minutes?'), 'last_N_min'),
    (_re.compile(r'last\s+minute'),              'last_1_min'),
    (_re.compile(r'last\s+(\d{1,6})\s+hours?'),   'last_N_hr'),
    (_re.compile(r'last\s+hour'),                'last_1_hr'),
    (_re.compile(r'last\s+night'),               'last_night'),
    (_re.compile(r'last\s+week'),                'last_week'),
    (_re.compile(r'last\s+(\d{1,6})\s+days?'),    'last_N_days'),
    (_re.compile(r'\btonight\b'),              'tonight'),
    (_re.compile(r'\btoday\b'),                'today'),
    (_re.compile(r'\byesterday\b'),            'yesterday'),
    (_re.compile(r'\brecent\b'),               'recent'),
]

def _nl_time_window(key, match=None):
    """Return (since_ts, until_ts). until_ts=None means open-ended (up to now)."""
    now_ts = int(time.time())
    now_dt = _dt.datetime.now()
    midnight = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    if key == 'last_N_min':
        return now_ts - int(match.group(1)) * 60, None
    if key == 'last_1_min':
        return now_ts - 60, None
    if key == 'last_N_hr':
        return now_ts - int(match.group(1)) * 3600, None
    if key == 'last_1_hr':
        return now_ts - 3600, None
    if key == 'last_night':
        # yesterday 20:00 -> today 06:00
        since = midnight - _dt.timedelta(hours=4)
        until = midnight + _dt.timedelta(hours=6)
        return int(since.timestamp()), int(until.timestamp()) if now_dt.hour >= 6 else None
    if key == 'last_week':
        return now_ts - 7 * 86400, None
    if key == 'last_N_days':
        return now_ts - int(match.group(1)) * 86400, None
    if key == 'today':
        return int(midnight.timestamp()), None
    if key == 'yesterday':
        yd = midnight - _dt.timedelta(days=1)
        return int(yd.timestamp()), int(midnight.timestamp())
    if key == 'tonight':
        tonight_start = midnight + _dt.timedelta(hours=18)
        tonight_end   = midnight + _dt.timedelta(days=1)
        return int(tonight_start.timestamp()), int(tonight_end.timestamp())
    if key == 'N_min_ago':
        return now_ts - int(match.group(1)) * 60, None
    if key == 'N_hr_ago':
        return now_ts - int(match.group(1)) * 3600, None
    if key == 'recent':
        return now_ts - 1800, None  # last 30 minutes
    return now_ts - 3600, None
_NL_LEVEL_WORDS = frozenset({'error','errors','warning','warnings','warn','info','critical','crit','fatal'})
_NL_LEVEL_PATTERNS = [
    (_re.compile(r'\b(error|errors|critical|crit|fatal)\b'), 'error'),
    (_re.compile(r'\b(warning|warnings|warn)\b'), 'warning'),
    (_re.compile(r'\binfo\b'), 'info'),
]

def _quick_nl_parse(q: str, known_containers=None) -> dict:
    ql = q.lower()
    result = {}
    for pat, key in _NL_TIME_PHRASES:
        m = pat.search(ql)
        if m:
            since_ts, until_ts = _nl_time_window(key, m)
            result['since_ts'] = since_ts
            if until_ts is not None:
                result['until_ts'] = until_ts
            break
    for pat, lvl in _NL_LEVEL_PATTERNS:
        if pat.search(ql):
            result['level'] = lvl
            break
    container_words = set()
    if known_containers:
        short_map = {}
        for full in known_containers:
            short = full
            if short.startswith('docker-'):
                short = short[7:]
            short = _re.sub(r'-\d+$', '', short)
            short_map[short] = full
        for w in _re.findall(r'\b[a-z][a-z0-9-]{1,}\b', ql):
            if w in short_map:
                result['container'] = short_map[w]
                container_words.add(w)
                break
    words = _re.findall(r'\b[a-z][a-z0-9]{2,}\b', ql)
    for w in words:
        if w in _NL_STOPWORDS or w in _NL_TIME_WORDS:
            continue
        if w in _NL_LEVEL_WORDS:
            continue
        if w in container_words:
            continue
        result['search'] = w  # the index does the stemming
        break
    return result

LOGIN_HTML = """<!DOCTYPE html>
<html lang="en">
<head><title>Fathom — Login</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:system-ui,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;background:#11111b;color:#cdd6f4}
form{background:#1e1e2e;border:1px solid #313244;padding:2rem 2rem 1.75rem;border-radius:.6rem;min-width:300px;display:flex;flex-direction:column;gap:.9rem}
h2{font-size:1rem;font-weight:600;color:#cba6f7;letter-spacing:-.01em}
input{background:#181825;border:1px solid #45475a;color:#cdd6f4;padding:.55rem .8rem;border-radius:.35rem;font-size:.9rem;outline:none;width:100%}
input:focus{border-color:#cba6f7}
input::placeholder{color:#585b70}
button{background:#cba6f7;color:#11111b;border:none;padding:.6rem;border-radius:.35rem;font-size:.9rem;font-weight:600;cursor:pointer;margin-top:.1rem}
button:hover{opacity:.9}
.err{color:#f38ba8;font-size:.8rem}
</style></head>
<body>
<form method="post" action="/auth/login">
  <h2>Fathom</h2>
  <!--ERR-->
  <input name="username" placeholder="Username" required autofocus autocomplete="username">
  <input name="password" type="password" placeholder="Password" required autocomplete="current-password">
  <button type="submit">Sign in</button>
</form>
</body></html>"""

# SQLite integers are 64-bit; anything larger is a bad request, not a server error
Num = Annotated[int, Query(ge=0, le=2**62)]
Limit = Annotated[int, Query(ge=1, le=10000)]

app = FastAPI(title="Fathom", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")

# --- Auth routes (no auth dependency) ---

@app.get("/login", response_class=HTMLResponse)
async def login_page():
    return HTMLResponse(LOGIN_HTML)

@app.post("/auth/login")
async def do_login(request: Request):
    from urllib.parse import parse_qs
    body = await request.body()
    params = parse_qs(body.decode())
    username = params.get("username", [""])[0]
    password = params.get("password", [""])[0]
    if not check_credentials(username, password):
        return HTMLResponse(
            LOGIN_HTML.replace("<!--ERR-->", '<p class="err">Invalid credentials</p>'),
            status_code=401
        )
    resp = RedirectResponse("/", status_code=303)
    resp.set_cookie("fathom_session", make_session_cookie(),
                    max_age=7 * 86400, httponly=True, samesite="lax")
    return resp

@app.post("/auth/logout")
async def do_logout(_=Depends(require_auth)):
    resp = RedirectResponse("/login", status_code=303)
    resp.delete_cookie("fathom_session")
    return resp

# --- App routes ---

@app.get("/", response_class=HTMLResponse)
async def index(request: Request, _=Depends(require_auth)):
    return templates.TemplateResponse("index.html", {"request": request, "auth_disabled": AUTH_DISABLED})

@app.get("/health")
async def health():
    return {"status": "ok", "ts": int(time.time())}

@app.get("/api/logs")
async def logs(
    container: str = None, level: str = None, project: str = None,
    since: Num = None, until: Num = None, limit: Limit = 300, offset: Num = 0, q: str = None,
    _=Depends(require_auth)
):
    return db.get_logs(container=container, level=level, project=project,
                       since=since, until=until, limit=limit, offset=offset, q=q)

@app.get("/api/search")
async def search(q: str = "", limit: Limit = 200, _=Depends(require_auth)):
    if not q.strip():
        return db.get_logs(limit=limit)
    # Parse NL signals first — detects time/level/container before FTS5 fires
    known = db.get_distinct_containers()
    quick = _quick_nl_parse(q, known)
    has_nl = any(k in quick for k in ('since_ts', 'level', 'container'))
    q_since = quick.get('since_ts')
    q_until = quick.get('until_ts')
    q_level = quick.get("level")
    q_container = quick.get("container")
    q_kw = quick.get("search")
    if has_nl:
        # Structured path: FTS5 keyword + DB filters for time/level/container
        if q_kw:
            return db.fts_search(q_kw, limit=limit, since=q_since, until=q_until, level=q_level, container=q_container)
        return db.get_logs(container=q_container, level=q_level, since=q_since, until=q_until, limit=limit)
    # Pure keyword — no NL signals detected, use raw FTS5
    results = db.fts_search(q, limit=limit)
    # Ollama fallback — only for queries that look NL but quick parse missed.
    # One or two words are a plain keyword search: no match means no results.
    if results or len(q.split()) < 3:
        return results
    loop = asyncio.get_event_loop()
    filters = await loop.run_in_executor(None, nl_to_filter, q)
    try: o_since = min(max(int(time.time() - float(filters.get("since_hours")) * 3600), 1), 2**62)
    except (TypeError, ValueError, OverflowError): o_since = None
    o_kw = filters.get("search")
    if o_kw:
        return db.fts_search(str(o_kw), limit=limit, since=o_since)
    if not (filters.get("container") or filters.get("level") or o_since):
        return []  # nothing understood: say so instead of showing unrelated lines
    return db.get_logs(
        container=filters.get("container"),
        level=filters.get("level"),
        since=o_since,
        limit=limit
    )

@app.get("/api/context/{log_id}")
async def context(log_id: Annotated[int, Path(ge=0, le=2**62)], container: str = Query(...), window: Limit = 20, _=Depends(require_auth)):
    return db.get_context(log_id, container, window)

@app.get("/api/counts")
async def counts(_=Depends(require_auth)):
    return db.get_counts()

@app.get("/api/projects")
async def projects(_=Depends(require_auth)):
    return db.get_projects()

@app.get("/api/stream")
async def stream(request: Request, _=Depends(require_auth)):
    """SSE live log stream."""
    q: asyncio.Queue = asyncio.Queue(maxsize=2000)
    _subscribers.append(q)
    async def gen():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    entry = await asyncio.wait_for(q.get(), timeout=20.0)
                    yield "data: " + json.dumps(entry) + "\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except (asyncio.CancelledError, GeneratorExit):
            pass
        finally:
            try:
                _subscribers.remove(q)
            except ValueError:
                pass
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

# --- Mute (filters) ---

@app.get("/api/filters")
async def get_filters(_=Depends(require_auth)):
    return db.get_filters()

@app.post("/api/filters")
async def add_filter(req: Request, _=Depends(require_auth)):
    body = await req.json()
    db.add_filter(body.get("container"), body["pattern"], body.get("is_regex", False))
    return {"ok": True}

@app.delete("/api/filters/{filter_id}")
async def delete_filter(filter_id: int, _=Depends(require_auth)):
    db.delete_filter(filter_id)
    return {"ok": True}

# --- Flares (alert rules) ---

@app.get("/api/alerts")
async def get_alerts(_=Depends(require_auth)):
    return db.get_alert_rules()

@app.post("/api/alerts")
async def add_alert(req: Request, _=Depends(require_auth)):
    body = await req.json()
    db.add_alert_rule(
        body["container"], body["pattern"],
        body.get("threshold", 5), body.get("window_minutes", 5),
        body["webhook_url"], body["webhook_type"]
    )
    return {"ok": True}

@app.delete("/api/alerts/{rule_id}")
async def delete_alert(rule_id: int, _=Depends(require_auth)):
    db.delete_alert_rule(rule_id)
    return {"ok": True}

@app.get("/api/containers/status")
def containers_status(_=Depends(require_auth)):
    import docker as docker_sdk
    try:
        client = docker_sdk.DockerClient(base_url="unix://var/run/docker.sock")
        return {c.name: c.status for c in client.containers.list(all=True)}
    except Exception:
        return {}
