import asyncio, logging
import docker
from database import insert_log
from sources.events import collect_events
from sources.logs import TAIL_POOL, tail_container

log = logging.getLogger("fathom.collector")

_tail_tasks: dict[str, asyncio.Task] = {}
_stop_events: dict[str, asyncio.Event] = {}

def _get_container_meta(name: str):
    try:
        client = docker.DockerClient(base_url="unix://var/run/docker.sock")
        c = client.containers.get(name)
        labels = c.labels or {}
        return (
            c.image.tags[0] if c.image.tags else "",
            labels.get("com.docker.compose.project")
        )
    except Exception:
        return "", None

async def _start_tail(name: str):
    old = _tail_tasks.get(name)
    if old and not old.done() and not _stop_events[name].is_set():
        return
    stop_ev = _stop_events[name] = asyncio.Event()
    _tail_tasks[name] = asyncio.create_task(_run_tail(name, old, stop_ev), name=f"tail-{name}")
    log.info("Started tail for %s", name)

async def _run_tail(name: str, old: asyncio.Task | None, stop_ev: asyncio.Event):
    # The previous run may still be storing its last lines. The new tail resumes after them.
    if old and not old.done():
        await asyncio.wait({old}, timeout=10)
        if not old.done():
            old.cancel()
            await asyncio.wait({old}, timeout=10)
    image, project = await asyncio.get_running_loop().run_in_executor(TAIL_POOL, _get_container_meta, name)
    await tail_container(name, image, project, insert_log, stop_ev)

async def _stop_tail(name: str):
    # Not cancelled: Docker ends the stream itself, after the lines that say why the container died.
    if name in _stop_events:
        _stop_events[name].set()
    log.info("Stopping tail for %s", name)

async def start_collector():
    # starts a tail for every running container on each connect, then follows start/stop events
    await collect_events(insert_log, on_container_start=_start_tail, on_container_stop=_stop_tail)
