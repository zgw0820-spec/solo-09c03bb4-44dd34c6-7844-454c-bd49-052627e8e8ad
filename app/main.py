"""Kubernetes Service 拓扑路由演练 —— FastAPI 入口。"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .lab import lab_engine
from .solver import MAX_ENDPOINTS, MAX_ZONES, ValidationError
from .store import store

app = FastAPI(title="Topology Routing Lab", version="1.1.0")

STATIC_DIR = Path(__file__).parent / "static"


class ConfigIn(BaseModel):
    zone_rates: Optional[Dict[str, float]] = None
    capacities: Optional[Dict[str, float]] = None  # 端点 id -> 承载上限


class ReadyIn(BaseModel):
    ready: bool


class SimulateIn(BaseModel):
    source_zone: str
    count: int = Field(gt=0, le=10000)


class LabSendIn(BaseModel):
    source_zone: str
    wait_ms: float = Field(default=600, ge=10, le=10000)  # 每次尝试的等待时限
    retry: bool = True  # 首投超时且有其他候选时，换端点重试一次


class LabSettingIn(BaseModel):
    endpoint_id: str
    service_ms: Optional[float] = Field(default=None, ge=0, le=60000)
    max_inflight: Optional[int] = Field(default=None, ge=0, le=1000)


class LabSettingsIn(BaseModel):
    settings: List[LabSettingIn]


@app.exception_handler(ValidationError)
async def validation_error_handler(_request, exc: ValidationError):
    raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/state")
async def get_state():
    return store.snapshot()


@app.post("/api/import")
async def import_slice(payload: dict):
    # 直接接受原始 JSON 文本形式的 EndpointSlice 对象
    import json

    try:
        raw = json.dumps(payload, ensure_ascii=False)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=f"请求体不是合法 JSON: {exc}")
    try:
        snap = await store.load_slice(raw)
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    # 重新导入 => 演练开启新一轮：旧轮请求不得重试或改动新轮名额
    lab_engine.start_round("import")
    return snap


@app.post("/api/config")
async def update_config(cfg: ConfigIn):
    try:
        return await store.update_config(cfg.zone_rates, cfg.capacities)
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/endpoints/{endpoint_id}/ready")
async def set_ready(endpoint_id: str, body: ReadyIn):
    try:
        return await store.set_ready(endpoint_id, body.ready)
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/simulate")
async def simulate(body: SimulateIn):
    try:
        return await store.simulate(body.source_zone, body.count)
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/reset")
async def reset():
    await store.reset()
    # 重置 => 演练开启新一轮，隔离上一轮的重试与名额
    lab_engine.start_round("reset")
    return {"ok": True}


# ---------- 超时重试 · 在途名额试发模式 ----------


@app.get("/api/lab/state")
async def lab_get_state():
    return lab_engine.state_snapshot()


@app.post("/api/lab/send")
async def lab_send(body: LabSendIn):
    try:
        return await lab_engine.send_request(
            body.source_zone, body.wait_ms, body.retry
        )
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/lab/settings")
async def lab_update_settings(body: LabSettingsIn):
    try:
        store.update_lab_settings(
            [item.model_dump(exclude_none=True) for item in body.settings]
        )
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return lab_engine.state_snapshot()


@app.get("/api/limits")
async def limits():
    return {"max_zones": MAX_ZONES, "max_endpoints": MAX_ENDPOINTS}


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
