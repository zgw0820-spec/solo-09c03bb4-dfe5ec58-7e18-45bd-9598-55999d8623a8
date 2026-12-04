"""FastAPI application for the QPACK blocked-stream drill page."""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Literal

import pylsqpack
from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .samples import MANIFEST_BODY, MANIFEST_OBJECT, SAMPLES, TOTAL_HTTP1_WIRE_BYTES, TOTAL_RAW_FIELD_BYTES
from .qpack_engine import Session
from .scenarios import run_comparison
from .snapshots import SnapshotCorrupt, SnapshotNotFound, SnapshotStore

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

# Saved drill scenes live here as JSON files; docker-compose mounts a named
# volume at this path so share links survive container restarts.
DATA_DIR = Path(os.environ.get("QPACK_DRILL_DATA_DIR", str(BASE_DIR.parent / "data")))

app = FastAPI(
    title="HTTP/3 QPACK 动态表阻塞演练",
    description="FastAPI + pylsqpack 实编解码的 QPACK 阻塞流/动态表演练页",
    version="1.0.0",
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

_sessions: dict[str, Session] = {}
_sessions_lock = threading.Lock()
_MAX_SESSIONS = 32

snapshot_store = SnapshotStore(DATA_DIR / "snapshots")


class SessionCreateIn(BaseModel):
    cap: int = Field(default=2, ge=0, le=16)
    hold_encoder: bool = True
    hold_feedback: bool = False
    table_capacity: int = Field(default=4096, ge=64, le=65536)


class GateIn(BaseModel):
    channel: Literal["encoder", "feedback"]
    held: bool


class SnapshotSaveIn(BaseModel):
    label: str = Field(default="", max_length=120)


def _get_session(sid: str) -> Session:
    with _sessions_lock:
        sess = _sessions.get(sid)
    if sess is None:
        raise HTTPException(status_code=404, detail=f"session {sid} not found")
    return sess


def _register_session(sess: Session) -> None:
    with _sessions_lock:
        _sessions[sess.id] = sess
        # Simple bounded registry: drop the oldest sessions.
        if len(_sessions) > _MAX_SESSIONS:
            for old_id in list(_sessions)[: len(_sessions) - _MAX_SESSIONS]:
                _sessions.pop(old_id, None)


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
    _register_session(sess)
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


# ------------------------------------------------------------- snapshots
def _snapshot_meta(sess: Session, snap: dict, label: str) -> dict:
    """Small display summary stored next to the replayable state."""
    gates = snap["gates"]
    return {
        "label": label,
        "source_session": sess.id,
        "cap": snap["cap"],
        "table_capacity": snap["table_capacity"],
        "tick": snap["tick"],
        "status": snap["status"],
        "ops": snap["ops_count"],
        "decode_order_ids": snap["decode_order_ids"],
        "potential_blocked": snap["potential_blocked"],
        "max_potential": snap["max_potential"],
        "acked_sids": snap["acked_sids"],
        "receiver_blocked_ids": [
            s["sample_id"] for s in snap["streams"] if s["phase"] == "blocked"
        ],
        "cap_deferred_ids": snap["cap_deferred_ids"],
        "gates": {
            "encoder": {"held": gates["encoder"]["held"], **{
                "queue_chunks": gates["encoder"]["queue_chunks"],
                "queue_bytes": gates["encoder"]["queue_bytes"],
            }},
            "feedback": {"held": gates["feedback"]["held"], **{
                "queue_chunks": gates["feedback"]["queue_chunks"],
                "queue_bytes": gates["feedback"]["queue_bytes"],
            }},
        },
        "stats": {
            "header_block_bytes": snap["stats"]["header_block_bytes"],
            "table_update_bytes": snap["stats"]["table_update_bytes"],
            "feedback_bytes": snap["stats"]["feedback_bytes"],
            "qpack_total_bytes": snap["stats"]["qpack_total_bytes"],
        },
    }


@app.post("/api/sessions/{sid}/snapshots", status_code=201)
def save_snapshot(sid: str, body: SnapshotSaveIn | None = Body(default=None)) -> dict:
    """Save the current drill scene; the returned link restores it later.

    The export happens under the session lock, so it can run while the round
    is auto-advancing without ever cutting into the middle of a step or a
    gate operation.
    """
    sess = _get_session(sid)
    label = (body.label if body else "").strip()
    state, snap = sess.export_state_with_snapshot()
    meta = _snapshot_meta(sess, snap, label)
    record = snapshot_store.save(state, meta)
    snap_id = record["id"]
    return {
        "snapshot_id": snap_id,
        "url_path": f"/?restore={snap_id}",
        "meta": record["meta"],
        "created_at": record["created_at"],
    }


@app.get("/api/snapshots")
def list_snapshots() -> dict:
    return {"snapshots": snapshot_store.list()}


@app.post("/api/snapshots/{snap_id}/restore")
def restore_snapshot(snap_id: str) -> dict:
    """Rebuild an independent simulated connection from a saved scene."""
    try:
        record = snapshot_store.get(snap_id)
    except SnapshotNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except SnapshotCorrupt as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        sess = Session.restore(record["state"], restored_from=snap_id)
    except Exception as exc:
        # Restore failed: nothing is registered; the caller's current round
        # is untouched (the page keeps it and only swaps on success).
        raise HTTPException(status_code=400, detail=f"restore failed: {type(exc).__name__}: {exc}") from exc
    _register_session(sess)
    return sess.snapshot()


@app.delete("/api/snapshots/{snap_id}")
def delete_snapshot(snap_id: str) -> dict:
    try:
        deleted = snapshot_store.delete(snap_id)
    except SnapshotNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if not deleted:
        raise HTTPException(status_code=404, detail=f"snapshot {snap_id} not found")
    return {"deleted": True, "snapshot_id": snap_id}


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
