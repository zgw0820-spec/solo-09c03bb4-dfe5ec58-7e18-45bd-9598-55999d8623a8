"""Headless scripted runs used by the cross-capability comparison table and
by the self-test suite.  These drive the exact same :class:`Session` the web
page drives, only without HTTP."""

from __future__ import annotations

from typing import Any

from .qpack_engine import Session


def run_script(cap: int, script: str = "encoder_hold", table_capacity: int = 4096) -> dict[str, Any]:
    """Run one deterministic scenario for a cap.

    ``encoder_hold``: the encoder lane starts detained; the scheduler sends the
    batch, download repeats block at the receiver (and the cap parks overflow);
    then the encoder lane is released and everything continues.

    ``feedback_hold``: the encoder lane is open but decoder feedback is detained;
    the receiver decodes the first budget-sized repeats while the encoder's
    ack accounting stays stale, so the cap parks the next repeat; releasing the
    feedback lane flushes acks and the rest follows.
    """
    if script == "encoder_hold":
        sess = Session(cap=cap, hold_encoder=True, hold_feedback=False,
                      table_capacity=table_capacity)
        sess.run_until_idle()
        mid = _mid_state(sess)
        sess.set_gate("encoder", False)
        sess.run_until_idle()
    elif script == "feedback_hold":
        sess = Session(cap=cap, hold_encoder=False, hold_feedback=True,
                      table_capacity=table_capacity)
        sess.run_until_idle()
        mid = _mid_state(sess)
        sess.set_gate("feedback", False)
        sess.run_until_idle()
    else:
        raise ValueError(f"unknown script {script!r}")

    snap = sess.snapshot()
    return {
        "cap": cap,
        "script": script,
        "mid": mid,
        "final": _row(snap),
        "snapshot": snap,
    }


def _mid_state(sess: Session) -> dict[str, Any]:
    return {
        "tick": sess.tick,
        "status": sess.status(),
        "potential_blocked": sess.potential_blocked,
        "max_potential": sess.max_potential,
        "acked_sids": sorted(sess.acked_sids),
        "decode_order_ids": [sess.streams[sid].sample.id for sid in sess.decode_order],
        "receiver_blocked_ids": [
            sess.streams[sid].sample.id
            for sid in sess.order
            if sess.streams[sid].phase == "blocked"
        ],
        "cap_deferred_ids": [
            sess.streams[sid].sample.id
            for sid in sess.order
            if sess.streams[sid].was_cap_deferred
            and sess.streams[sid].phase != "decoded"
        ],
        "feedback_queued_bytes": sum(len(c.data) for c in sess.fb_queue),
        "encoder_queued_bytes": sum(len(c.data) for c in sess.enc_queue),
    }


def _row(snap: dict[str, Any]) -> dict[str, Any]:
    st = snap["stats"]
    return {
        "cap": snap["cap"],
        "header_block_bytes": st["header_block_bytes"],
        "table_update_bytes": st["table_update_bytes"],
        "settings_bytes": st["settings_bytes"],
        "feedback_bytes": st["feedback_bytes"],
        "qpack_total_bytes": st["qpack_total_bytes"],
        "raw_field_bytes": st["raw_field_bytes"],
        "raw_http1_wire_bytes": st["raw_http1_wire_bytes"],
        "saved_field_bytes": st["saved_field_bytes"],
        "saving_pct_vs_field": st["saving_pct_vs_field"],
        "saving_pct_vs_wire": st["saving_pct_vs_wire"],
        "decode_order_ids": snap["decode_order_ids"],
        "receiver_blocked_ids": [
            snap["streams"][i]["sample_id"]
            for i, sid in enumerate(snap["order"])
            if snap["streams"][i]["was_blocked"]
        ],
        "cap_deferred_ids": snap["cap_deferred_ids"],
        "max_potential": snap["max_potential"],
        "all_verified": snap["all_verified"],
        "stream_bytes": [
            {
                "id": s["sample_id"],
                "sid": s["sid"],
                "phase": s["phase"],
                "block_bytes": s["block_bytes"],
                "enc_update_bytes": s["enc_update_bytes"],
                "feedback_bytes": s["feedback_bytes"],
                "uses_dynamic": s["uses_dynamic"],
                "decode_order": s["decode_order"],
                "verified": s["verified"],
            }
            for s in snap["streams"]
        ],
    }


def run_comparison(caps: list[int], script: str = "encoder_hold") -> list[dict[str, Any]]:
    rows = []
    scripts = ["encoder_hold", "feedback_hold"] if script == "both" else [script]
    for sc in scripts:
        for cap in caps:
            result = run_script(cap, sc)
            row = result["final"]
            row["script"] = sc
            row["mid"] = result["mid"]
            rows.append(row)
    return rows
