"""FastAPI 入口：试拨页、试拨 API、会话快照、分机信令代理。"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .config import EXTENSIONS
from .ctrl_http import http_json
from .models import DialRequest
from .orchestrator import DialManager
from .sip_endpoint import SIPEndpoint

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("dutydial.web")

STATIC_DIR = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    from .config import SIP_BIND_HOST, SIP_BIND_PORT

    endpoint = SIPEndpoint(SIP_BIND_HOST, SIP_BIND_PORT)
    await endpoint.start()
    manager = DialManager(endpoint)
    endpoint.on_message = lambda msg, addr, raw: manager.inbox.put_nowait((msg, addr, raw))
    manager.start_worker()
    app.state.manager = manager
    log.info("DutyDial web ready; extensions=%s",
             {k: f"{t.sip_host}:{t.sip_port}" for k, t in EXTENSIONS.items()})
    try:
        yield
    finally:
        await manager.aclose()
        endpoint.close()


app = FastAPI(
    title="维修值班台 · SIP/UDP 双分机试拨",
    version="1.0.0",
    description="信令演示：首拨 1001，补拨 1002，首接听决胜，落选路 CANCEL/BYE。",
    lifespan=lifespan,
)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/api/state")
async def api_state() -> dict:
    manager: DialManager = app.state.manager
    return manager.public_state()


@app.post("/api/dial")
async def api_dial(req: DialRequest) -> dict:
    if req.second_dial_delay >= req.total_timeout:
        raise HTTPException(status_code=422,
                            detail="补拨时点（second_dial_delay）必须早于总时限（total_timeout）")
    manager: DialManager = app.state.manager
    session = await manager.start_dial(req)
    return {"session_id": session.id}


@app.get("/api/sessions/{sid}")
async def api_session(sid: str) -> dict:
    manager: DialManager = app.state.manager
    s = manager.sessions.get(sid)
    if s is None:
        raise HTTPException(status_code=404, detail="会话不存在")
    return manager.snapshot(s)


@app.post("/api/sessions/{sid}/hangup")
async def api_hangup(sid: str) -> dict:
    manager: DialManager = app.state.manager
    try:
        return await manager.hangup(sid)
    except KeyError:
        raise HTTPException(status_code=404, detail="会话不存在") from None


@app.get("/api/extensions/{key}/signaling")
async def api_extension_signaling(
    key: str, limit: int = Query(400, ge=1, le=2000)
) -> dict:
    target = EXTENSIONS.get(key)
    if target is None:
        raise HTTPException(status_code=404, detail=f"未知分机 {key}")
    try:
        data = await asyncio.to_thread(
            http_json, f"{target.http_url.rstrip('/')}/signaling?limit={limit}"
        )
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"读取分机 {key} 信令失败: {e}") from e
    return data


@app.post("/api/extensions/{key}/reset")
async def api_extension_reset(key: str) -> dict:
    target = EXTENSIONS.get(key)
    if target is None:
        raise HTTPException(status_code=404, detail=f"未知分机 {key}")
    try:
        data = await asyncio.to_thread(
            http_json, f"{target.http_url.rstrip('/')}/reset", "POST", {}
        )
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"重置分机 {key} 失败: {e}") from e
    return data


@app.get("/api/healthz")
async def healthz() -> dict:
    return {"ok": True, "service": "duty-dial-web"}
