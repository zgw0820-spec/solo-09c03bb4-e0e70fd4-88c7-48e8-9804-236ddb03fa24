"""FastAPI 入口：试拨页、试拨 API、并发试拨 API、会话快照、分机信令代理。"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .burst import BurstManager
from .config import EXTENSIONS
from .ctrl_http import http_json
from .models import BurstRequest, DialRequest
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
    burst_manager = BurstManager(endpoint)

    def dispatch(msg, addr, raw) -> None:
        # 按 Call-ID 路由：双路试拨会话走队列异步处理；并发试拨会话同步处理
        cid = msg.header("Call-ID") or ""
        if cid in manager.call_index:
            manager.inbox.put_nowait((msg, addr, raw))
        else:
            burst_manager.handle_message(msg, addr, raw)

    endpoint.on_message = dispatch
    manager.start_worker()
    app.state.manager = manager
    app.state.burst_manager = burst_manager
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
    burst_manager: BurstManager = app.state.burst_manager
    if burst_manager.has_running():
        raise HTTPException(status_code=409,
                            detail="有并发试拨正在进行，请待其结束后再试拨（两者共用一号分机）")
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


# ---------- 并发试拨（共享调度演示） ----------
@app.post("/api/bursts")
async def api_burst(req: BurstRequest) -> dict:
    if req.cancel_count > req.count:
        raise HTTPException(status_code=422,
                            detail="提前撤销路数（cancel_count）不能超过并发路数（count）")
    manager: DialManager = app.state.manager
    if manager.has_running():
        raise HTTPException(status_code=409,
                            detail="有双分机试拨正在进行，请待其结束后再发起并发试拨（两者共用一号分机）")
    burst_manager: BurstManager = app.state.burst_manager
    session = await burst_manager.start_burst(req)
    return {"session_id": session.id}


@app.get("/api/bursts/{sid}")
async def api_burst_snapshot(sid: str) -> dict:
    burst_manager: BurstManager = app.state.burst_manager
    s = burst_manager.sessions.get(sid)
    if s is None:
        raise HTTPException(status_code=404, detail="并发会话不存在")
    return burst_manager.snapshot(s)


@app.get("/api/extensions/{key}/state")
async def api_extension_state(key: str) -> dict:
    """代理分机 /state：配置 + 共享调度指标（等待线程峰值等）。"""
    target = EXTENSIONS.get(key)
    if target is None:
        raise HTTPException(status_code=404, detail=f"未知分机 {key}")
    try:
        return await asyncio.to_thread(
            http_json, f"{target.http_url.rstrip('/')}/state"
        )
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"读取分机 {key} 状态失败: {e}") from e


@app.get("/api/extensions/{key}/calls")
async def api_extension_calls(key: str) -> dict:
    """代理分机 /calls：每路呼叫的终态与实际发出时刻。"""
    target = EXTENSIONS.get(key)
    if target is None:
        raise HTTPException(status_code=404, detail=f"未知分机 {key}")
    try:
        return await asyncio.to_thread(
            http_json, f"{target.http_url.rstrip('/')}/calls"
        )
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"读取分机 {key} 呼叫列表失败: {e}") from e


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
