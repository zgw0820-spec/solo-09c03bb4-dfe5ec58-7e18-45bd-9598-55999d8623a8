"""FastAPI application for the QPACK blocked-stream drill page."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Literal

import pylsqpack
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .samples import MANIFEST_BODY, MANIFEST_OBJECT, SAMPLES, TOTAL_HTTP1_WIRE_BYTES, TOTAL_RAW_FIELD_BYTES
from .qpack_engine import Session
from .scenarios import run_comparison

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

app = FastAPI(
    title="HTTP/3 QPACK 动态表阻塞演练",
    description="FastAPI + pylsqpack 实编解码的 QPACK 阻塞流/动态表演练页",
    version="1.0.0",
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

_sessions: dict[str, Session] = {}
_sessions_lock = threading.Lock()
_MAX_SESSIONS = 32


class SessionCreateIn(BaseModel):
    cap: int = Field(default=2, ge=0, le=16)
    hold_encoder: bool = True
    hold_feedback: bool = False
    table_capacity: int = Field(default=4096, ge=64, le=65536)


class GateIn(BaseModel):
    channel: Literal["encoder", "feedback"]
    held: bool


def _get_session(sid: str) -> Session:
    with _sessions_lock:
        sess = _sessions.get(sid)
    if sess is None:
        raise HTTPException(status_code=404, detail=f"session {sid} not found")
    return sess


@app.get("/api/health")
def health() -> dict:
    return {
        "ok": True,
        "pylsqpack_version": pylsqpack.__version__,
        "codec": "pylsqpack (ls-qpack) real encode/decode",
        "samples": len(SAMPLES),
    }


@app.get("/api/samples")
def get_samples() -> dict:
    return {
        "samples": [
            {
                "id": s.id,
                "stream_id": s.stream_id,
                "kind": s.kind,
                "title": s.title,
                "blurb": s.blurb,
                "group": s.group,
                "rank": s.rank,
                "budget_expected": s.budget_expected,
                "headers": [{"name": n, "value": v} for n, v in s.headers],
                "raw_field_bytes": s.raw_field_bytes,
                "http1_wire_bytes": s.http1_wire_bytes,
            }
            for s in SAMPLES
        ],
        "totals": {
            "raw_field_bytes": TOTAL_RAW_FIELD_BYTES,
            "raw_http1_wire_bytes": TOTAL_HTTP1_WIRE_BYTES,
        },
        "manifest": MANIFEST_OBJECT,
    }


@app.get("/api/manifest")
def get_manifest() -> JSONResponse:
    return JSONResponse(
        content=json_safe_manifest(),
        headers={"Content-Type": "application/json; charset=utf-8", "X-QPACK-Drill": "manifest-sample"},
    )


def json_safe_manifest() -> dict:
    import json

    return json.loads(MANIFEST_BODY.decode("utf-8"))


@app.post("/api/sessions")
def create_session(body: SessionCreateIn) -> dict:
    try:
        sess = Session(
            cap=body.cap,
            hold_encoder=body.hold_encoder,
            hold_feedback=body.hold_feedback,
            table_capacity=body.table_capacity,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    with _sessions_lock:
        _sessions[sess.id] = sess
        # Simple bounded registry: drop the oldest sessions.
        if len(_sessions) > _MAX_SESSIONS:
            for old_id in list(_sessions)[: len(_sessions) - _MAX_SESSIONS]:
                _sessions.pop(old_id, None)
    return sess.snapshot()


@app.get("/api/sessions/{sid}")
def get_session(sid: str) -> dict:
    return _get_session(sid).snapshot()


@app.post("/api/sessions/{sid}/gate")
def set_gate(sid: str, body: GateIn) -> dict:
    sess = _get_session(sid)
    try:
        return sess.set_gate(body.channel, body.held)
    except Exception as exc:  # codec errors are surfaced as 400 with detail
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc


@app.post("/api/sessions/{sid}/step")
def step_session(sid: str) -> dict:
    sess = _get_session(sid)
    try:
        return sess.step()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc


@app.post("/api/sessions/{sid}/run")
def run_session(sid: str) -> dict:
    sess = _get_session(sid)
    try:
        return sess.run_until_idle()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc


@app.get("/api/compare")
def compare(caps: str = "0,1,2,3,4", script: Literal["encoder_hold", "feedback_hold", "both"] = "encoder_hold") -> dict:
    try:
        cap_list = [int(x) for x in caps.split(",") if x.strip() != ""]
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="caps must be comma-separated integers") from exc
    if not cap_list or any(not 0 <= c <= 16 for c in cap_list):
        raise HTTPException(status_code=400, detail="caps must be integers in [0,16]")
    try:
        rows = run_comparison(cap_list, script)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc
    return {"rows": rows, "caps": cap_list, "script": script}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))
