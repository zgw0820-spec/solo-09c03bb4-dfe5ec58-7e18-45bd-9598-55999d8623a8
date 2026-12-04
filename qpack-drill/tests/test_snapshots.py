"""Tests for save/restore of drill scenes (shareable snapshot links).

Covers:
* restoring a mid-round scene *with backlog* (detained encoder-stream table
  updates, blocked streams, cap-deferred streams, detained feedback) into an
  independent pylsqpack connection that can continue;
* independence between the original round, the saved record and every
  restored round;
* the on-disk store, including a "restart" (fresh store object on the same
  directory, as happens when the container restarts with its data volume);
* the HTTP API, including failure paths (unknown/corrupt snapshot) where the
  caller's current round must stay usable.
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient  # noqa: E402

import app.main as main  # noqa: E402
from app.main import app  # noqa: E402
from app.qpack_engine import Session  # noqa: E402
from app.snapshots import SnapshotCorrupt, SnapshotNotFound, SnapshotStore  # noqa: E402

STREAM_KEYS = (
    "sample_id", "sid", "phase", "send_order", "decode_order",
    "block_bytes", "enc_update_bytes", "feedback_bytes", "uses_dynamic",
    "block_hex", "enc_hex", "feedback_hex", "decoded_headers", "verified",
    "was_blocked", "was_cap_deferred", "blocked_tick", "decoded_tick",
)
CHUNK_KEYS = (
    "id", "channel", "seq", "label", "bytes", "hex",
    "origin_sid", "delivered", "delivery_tick",
)


def comparable(snap):
    """Project a session snapshot onto everything a restore must reproduce.

    Excludes the session id, wall-clock timings and the restore marker event
    (the only event a restored round legitimately adds).
    """
    events = [
        (e["tick"], e["channel"], e["level"], e["message"])
        for e in snap["events"]
        if not e.get("detail", {}).get("restored_from")
    ]
    return {
        "cap": snap["cap"],
        "table_capacity": snap["table_capacity"],
        "tick": snap["tick"],
        "status": snap["status"],
        "last_action": snap["last_action"],
        "potential_blocked": snap["potential_blocked"],
        "max_potential": snap["max_potential"],
        "acked_sids": snap["acked_sids"],
        "insert_count_ack": snap["insert_count_ack"],
        "dynamic_sent_sids": snap["dynamic_sent_sids"],
        "decode_order": snap["decode_order"],
        "gates": snap["gates"],
        "streams": [{k: s[k] for k in STREAM_KEYS} for s in snap["streams"]],
        "chunks": [{k: c[k] for k in CHUNK_KEYS} for c in snap["chunks"]],
        "stats": snap["stats"],
        "receiver_blocked_sids": snap["receiver_blocked_sids"],
        "cap_deferred_ids": snap["cap_deferred_ids"],
        "ops_count": snap["ops_count"],
        "events": events,
    }


def make_backlogged_session():
    """cap=2, encoder lane detained, advanced to the settled mid-state:
    D2/D3 blocked at the receiver, D4 parked by the cap, the settings chunk
    and D2's 548B table update still queued behind the encoder gate."""
    sess = Session(cap=2, hold_encoder=True, hold_feedback=False)
    sess.run_until_idle()
    snap = sess.snapshot()
    assert snap["status"] == "settled"
    assert snap["receiver_blocked_sids"] == [3, 5]
    assert snap["gates"]["encoder"]["queue_chunks"] == 2
    return sess


class EngineRestoreTest(unittest.TestCase):
    def test_restore_mid_backlog_matches_and_continues(self):
        orig = make_backlogged_session()
        state = orig.export_state()
        self.assertEqual(state["version"], 1)
        self.assertGreater(len(state["ops"]), 0)

        restored = Session.restore(state, restored_from="snap001")
        rsnap = restored.snapshot()
        osnap = orig.snapshot()

        # The restored round reproduces the saved moment exactly...
        self.assertEqual(comparable(rsnap), comparable(osnap))
        # ...including the detained encoder-stream backlog and blocked streams.
        self.assertEqual(rsnap["gates"]["encoder"]["queue_bytes"], osnap["gates"]["encoder"]["queue_bytes"])
        self.assertGreaterEqual(rsnap["gates"]["encoder"]["queue_bytes"], 550)
        self.assertEqual(rsnap["receiver_blocked_sids"], [3, 5])
        self.assertEqual(rsnap["cap_deferred_ids"], ["D4"])
        self.assertEqual(rsnap["acked_sids"], [])
        self.assertEqual(rsnap["potential_blocked"], 2)
        # New independent identity, tagged with its origin.
        self.assertNotEqual(rsnap["id"], osnap["id"])
        self.assertEqual(rsnap["restored_from"], "snap001")
        self.assertIsNone(osnap["restored_from"])
        # The restore marker is the only extra event.
        self.assertEqual(len(rsnap["events"]), len(osnap["events"]) + 1)
        self.assertIn("snap001", rsnap["events"][-1]["message"])

        # The blocked streams really are pending inside the new pylsqpack
        # decoder: releasing the detained table updates resumes them.
        snap = restored.set_gate("encoder", False)
        self.assertEqual(snap["decode_order_ids"], ["D1", "M", "D2", "D3"])
        self.assertEqual(set(snap["acked_sids"]), {3, 5})
        snap = restored.run_until_idle()
        self.assertEqual(snap["status"], "done")
        self.assertTrue(snap["all_verified"])
        st = snap["stats"]
        self.assertEqual(
            (st["header_block_bytes"], st["table_update_bytes"], st["settings_bytes"], st["feedback_bytes"]),
            (605, 548, 3, 3),
        )
        self.assertEqual(st["qpack_total_bytes"], 1159)

    def test_restore_is_independent_of_original_and_record(self):
        orig = make_backlogged_session()
        state = orig.export_state()
        ops_before = len(state["ops"])

        restored = Session.restore(state)
        # The saved scene had the encoder gate detained: release it, then
        # drive the copy to completion.
        restored.set_gate("encoder", False)
        restored.run_until_idle()
        self.assertEqual(restored.snapshot()["status"], "done")

        # The original round is untouched by the restored round's progress.
        osnap = orig.snapshot()
        self.assertEqual(osnap["status"], "settled")
        self.assertEqual(osnap["receiver_blocked_sids"], [3, 5])
        self.assertEqual(osnap["decode_order_ids"], ["D1", "M"])
        # The exported record is unchanged by later operations anywhere.
        self.assertEqual(len(orig.export_state()["ops"]), ops_before)
        self.assertEqual(state["ops"], orig.export_state()["ops"])

        # The original can still continue on its own to the same finish.
        orig.set_gate("encoder", False)
        final = orig.run_until_idle()
        self.assertEqual(final["status"], "done")
        self.assertTrue(final["all_verified"])
        self.assertEqual(final["stats"]["qpack_total_bytes"], 1159)

    def test_feedback_backlog_preserved_by_restore(self):
        sess = Session(cap=2, hold_encoder=False, hold_feedback=True)
        sess.run_until_idle()
        mid = sess.snapshot()
        # Two Section Acks detained at the feedback gate; encoder-side
        # accounting still counts 2 potential blocked streams and parks D4.
        self.assertEqual(mid["gates"]["feedback"]["queue_chunks"], 2)
        self.assertEqual(mid["gates"]["feedback"]["queue_bytes"], 2)
        self.assertEqual(mid["acked_sids"], [])
        self.assertEqual(mid["potential_blocked"], 2)
        self.assertEqual(mid["cap_deferred_ids"], ["D4"])

        restored = Session.restore(sess.export_state())
        rsnap = restored.snapshot()
        self.assertEqual(comparable(rsnap), comparable(mid))
        # Detained feedback chunks are still queued in the restored round.
        self.assertEqual(rsnap["gates"]["feedback"]["queue_chunks"], 2)
        pending_fb = [c for c in rsnap["chunks"] if c["channel"] == "feedback" and not c["delivered"]]
        self.assertEqual([c["hex"] for c in pending_fb], ["83", "85"])

        snap = restored.set_gate("feedback", False)
        self.assertEqual(snap["potential_blocked"], 0)
        self.assertEqual(set(snap["acked_sids"]), {3, 5})
        final = restored.run_until_idle()
        self.assertEqual(final["status"], "done")
        self.assertEqual(final["decode_order_ids"], ["D1", "D2", "D3", "M", "D4"])
        self.assertTrue(final["all_verified"])

    def test_multiple_snapshots_of_same_round(self):
        sess = Session(cap=2, hold_encoder=True, hold_feedback=False)
        saves = []
        for _ in range(3):
            sess.step()
            saves.append(sess.export_state())
        sess.run_until_idle()
        saves.append(sess.export_state())

        ticks = []
        for i, state in enumerate(saves):
            restored = Session.restore(state)
            rsnap = restored.snapshot()
            ticks.append(rsnap["tick"])
            self.assertEqual(rsnap["ops_count"], i + 1 if i < 3 else len(saves[-1]["ops"]))
        self.assertEqual(ticks, [1, 2, 3, sess.tick])
        # Distinct moments: the first save has nothing decoded yet, the last
        # one has the full mid-state backlog.
        self.assertEqual(Session.restore(saves[0]).snapshot()["decode_order_ids"], ["D1"])
        self.assertEqual(Session.restore(saves[-1]).snapshot()["receiver_blocked_sids"], [3, 5])

    def test_restore_chain_from_restored_round(self):
        orig = make_backlogged_session()
        first = Session.restore(orig.export_state())
        first.set_gate("encoder", False)
        first.step()
        second = Session.restore(first.export_state())
        self.assertEqual(
            comparable(second.snapshot()),
            comparable(first.snapshot()),
        )
        final = second.run_until_idle()
        self.assertTrue(final["all_verified"])

    def test_export_never_cuts_into_a_step_or_gate(self):
        # While one thread keeps mutating the session (steps + gate flips,
        # what auto-advance does), concurrent exports must always observe a
        # boundary between completed operations: every exported state must
        # restore cleanly and its tick must equal the number of step ops.
        import threading

        sess = Session(cap=2, hold_encoder=True, hold_feedback=True)
        stop = threading.Event()
        errors = []

        def driver():
            try:
                for i in range(60):
                    sess.step()
                    if i % 5 == 4:
                        sess.set_gate("encoder" if i % 10 == 4 else "feedback", i % 3 == 0)
            except Exception as exc:  # pragma: no cover - surfaced below
                errors.append(exc)
            finally:
                stop.set()

        def exporter():
            while not stop.is_set():
                try:
                    state = sess.export_state()
                    restored = Session.restore(state)
                    self.assertEqual(
                        restored.tick,
                        sum(1 for op in state["ops"] if op["op"] == "step"),
                    )
                    self.assertEqual(restored.tick, len([e for e in state["ops"] if e["op"] == "step"]))
                    self.assertEqual(len(restored.op_log), len(state["ops"]))
                except Exception as exc:  # pragma: no cover - surfaced below
                    errors.append(exc)
                    return

        threads = [threading.Thread(target=driver)] + [
            threading.Thread(target=exporter) for _ in range(3)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])

    def test_restore_rejects_corrupt_state(self):
        good = make_backlogged_session().export_state()
        with self.assertRaises(ValueError):
            Session.restore({"version": 999, "ops": []})
        with self.assertRaises(ValueError):
            Session.restore({"version": 1})  # missing fields
        bad_op = dict(good, ops=[{"op": "explode"}])
        with self.assertRaises(ValueError):
            Session.restore(bad_op)
        bad_channel = dict(good, ops=[{"op": "gate", "channel": "sideways", "held": True}])
        with self.assertRaises(ValueError):
            Session.restore(bad_channel)
        bad_cap = dict(good, cap=99)
        with self.assertRaises(ValueError):
            Session.restore(bad_cap)
        not_a_list = dict(good, ops="step")
        with self.assertRaises(ValueError):
            Session.restore(not_a_list)


class SnapshotStoreTest(unittest.TestCase):
    def test_roundtrip_list_and_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(tmp, max_snapshots=10)
            sess = make_backlogged_session()
            state1 = sess.export_state()
            rec1 = store.save(state1, {"label": "first"})
            sess.step()
            rec2 = store.save(sess.export_state(), {"label": "second"})
            self.assertNotEqual(rec1["id"], rec2["id"])

            metas = store.list()
            self.assertEqual([m["id"] for m in metas], [rec2["id"], rec1["id"]])  # newest first
            self.assertEqual(metas[1]["label"], "first")

            got = store.get(rec1["id"])
            self.assertEqual(got["state"], state1)
            restored = Session.restore(got["state"])
            self.assertEqual(restored.tick, sess.tick - 1)

            # Simulate a container restart: a fresh store object over the same
            # directory (the data volume) still serves the saved links.
            store2 = SnapshotStore(tmp, max_snapshots=10)
            got2 = store2.get(rec1["id"])
            self.assertEqual(got2["state"], got["state"])
            self.assertEqual(len(store2.list()), 2)

            self.assertTrue(store2.delete(rec1["id"]))
            self.assertFalse(store2.delete(rec1["id"]))
            with self.assertRaises(SnapshotNotFound):
                store2.get(rec1["id"])

    def test_eviction_keeps_newest(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(tmp, max_snapshots=2)
            sess = Session(cap=2, hold_encoder=True, hold_feedback=False)
            ids = []
            for _ in range(4):
                sess.step()
                ids.append(store.save(sess.export_state(), {})["id"])
            remaining = {m["id"] for m in store.list()}
            self.assertEqual(remaining, set(ids[-2:]))
            with self.assertRaises(SnapshotNotFound):
                store.get(ids[0])

    def test_malformed_id_and_corrupt_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = SnapshotStore(tmp)
            for bad in ("../../etc/passwd", "nope", "", "a" * 13, "zzzzzzzzzzzz"):
                with self.assertRaises(SnapshotNotFound):
                    store.get(bad)
                with self.assertRaises(SnapshotNotFound):
                    store.delete(bad)
            # Corrupt file behind a well-formed id: get raises, list skips it.
            (Path(tmp) / "deadbeefdead.json").write_text("{not json", encoding="utf-8")
            with self.assertRaises(SnapshotCorrupt):
                store.get("deadbeefdead")
            self.assertEqual(store.list(), [])
            # Id-mismatched content is rejected too.
            rec = store.save(Session(cap=1).export_state(), {})
            path = Path(tmp) / f"{rec['id']}.json"
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["id"] = "0" * 12
            path.write_text(json.dumps(payload), encoding="utf-8")
            with self.assertRaises(SnapshotCorrupt):
                store.get(rec["id"])


class SnapshotApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.old_store = main.snapshot_store
        main.snapshot_store = SnapshotStore(Path(self.tmp.name) / "snaps")
        self.addCleanup(setattr, main, "snapshot_store", self.old_store)
        self.client = TestClient(app)

    def _mid_backlog_session(self) -> str:
        r = self.client.post("/api/sessions", json={"cap": 2, "hold_encoder": True, "hold_feedback": False})
        self.assertEqual(r.status_code, 200, r.text)
        sid = r.json()["id"]
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertEqual(r.json()["status"], "settled")
        self.assertEqual(r.json()["receiver_blocked_sids"], [3, 5])
        return sid

    def test_save_list_restore_flow_with_backlog(self):
        sid = self._mid_backlog_session()

        r = self.client.post(f"/api/sessions/{sid}/snapshots", json={"label": ""})
        self.assertEqual(r.status_code, 201, r.text)
        saved = r.json()
        snap_id = saved["snapshot_id"]
        self.assertTrue(saved["url_path"].endswith(snap_id))
        meta = saved["meta"]
        self.assertEqual(meta["receiver_blocked_ids"], ["D2", "D3"])
        self.assertEqual(meta["gates"]["encoder"]["queue_chunks"], 2)
        self.assertGreaterEqual(meta["gates"]["encoder"]["queue_bytes"], 550)
        self.assertEqual(meta["cap_deferred_ids"], ["D4"])

        r = self.client.get("/api/snapshots")
        self.assertEqual(r.status_code, 200)
        self.assertEqual([m["id"] for m in r.json()["snapshots"]], [snap_id])

        # Restore through the link: a new independent session appears.
        r = self.client.post(f"/api/snapshots/{snap_id}/restore")
        self.assertEqual(r.status_code, 200, r.text)
        restored = r.json()
        self.assertNotEqual(restored["id"], sid)
        self.assertEqual(restored["restored_from"], snap_id)
        self.assertEqual(restored["receiver_blocked_sids"], [3, 5])
        self.assertEqual(restored["gates"]["encoder"]["queue_chunks"], 2)
        self.assertEqual(restored["decode_order_ids"], ["D1", "M"])
        self.assertEqual(restored["potential_blocked"], 2)

        # Continue the restored round over HTTP: release the detained encoder
        # lane, then drain -- the backlog really unblocks the saved streams.
        r = self.client.post(f"/api/sessions/{restored['id']}/gate", json={"channel": "encoder", "held": False})
        self.assertEqual(r.json()["decode_order_ids"], ["D1", "M", "D2", "D3"])
        r = self.client.post(f"/api/sessions/{restored['id']}/run")
        self.assertEqual(r.json()["status"], "done")
        self.assertTrue(r.json()["all_verified"])

        # The original round did not move, and the saved record did not change.
        r = self.client.get(f"/api/sessions/{sid}")
        self.assertEqual(r.json()["status"], "settled")
        self.assertEqual(r.json()["decode_order_ids"], ["D1", "M"])
        r = self.client.get("/api/snapshots")
        self.assertEqual(r.json()["snapshots"][0]["tick"], meta["tick"])
        self.assertEqual(r.json()["snapshots"][0]["status"], "settled")

        # Restoring again yields another independent round at the saved moment.
        r = self.client.post(f"/api/snapshots/{snap_id}/restore")
        self.assertEqual(r.json()["status"], "settled")
        self.assertEqual(r.json()["decode_order_ids"], ["D1", "M"])

    def test_multiple_saves_same_round_have_own_links(self):
        sid = self._mid_backlog_session()
        ids = set()
        for _ in range(3):
            r = self.client.post(f"/api/sessions/{sid}/snapshots")
            self.assertEqual(r.status_code, 201, r.text)
            ids.add(r.json()["snapshot_id"])
        self.assertEqual(len(ids), 3)
        r = self.client.get("/api/snapshots")
        self.assertEqual(len(r.json()["snapshots"]), 3)
        for snap_id in ids:
            r = self.client.post(f"/api/snapshots/{snap_id}/restore")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["status"], "settled")

    def test_restore_survives_store_reload(self):
        # Same directory, fresh store object == container restart with volume.
        sid = self._mid_backlog_session()
        snap_id = self.client.post(f"/api/sessions/{sid}/snapshots").json()["snapshot_id"]
        main.snapshot_store = SnapshotStore(Path(self.tmp.name) / "snaps")
        r = self.client.post(f"/api/snapshots/{snap_id}/restore")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["receiver_blocked_sids"], [3, 5])
        r = self.client.post(f"/api/sessions/{r.json()['id']}/run")
        # Encoder gate was detained in the saved scene; run alone cannot
        # finish -- release it first, exactly like the interactive flow.
        self.assertEqual(r.json()["status"], "settled")
        r = self.client.post(f"/api/sessions/{r.json()['id']}/gate", json={"channel": "encoder", "held": False})
        r = self.client.post(f"/api/sessions/{r.json()['id']}/run")
        self.assertTrue(r.json()["all_verified"])

    def test_restore_failures_leave_current_round_usable(self):
        sid = self._mid_backlog_session()
        # Unknown id -> 404.
        r = self.client.post("/api/snapshots/000000000000/restore")
        self.assertEqual(r.status_code, 404)
        # Malformed id -> 404 (never a path escape).
        r = self.client.post("/api/snapshots/..%2F..%2Fetc%2Fpasswd/restore")
        self.assertEqual(r.status_code, 404)
        # Corrupt file behind a well-formed id -> 400.
        snap_id = self.client.post(f"/api/sessions/{sid}/snapshots").json()["snapshot_id"]
        path = Path(self.tmp.name) / "snaps" / f"{snap_id}.json"
        path.write_text("{broken", encoding="utf-8")
        r = self.client.post(f"/api/snapshots/{snap_id}/restore")
        self.assertEqual(r.status_code, 400)
        self.assertIn("not valid JSON", r.json()["detail"])
        # The current round is untouched and still advances.
        r = self.client.post(f"/api/sessions/{sid}/gate", json={"channel": "encoder", "held": False})
        self.assertEqual(r.status_code, 200)
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertTrue(r.json()["all_verified"])

    def test_delete_snapshot(self):
        sid = self._mid_backlog_session()
        snap_id = self.client.post(f"/api/sessions/{sid}/snapshots").json()["snapshot_id"]
        r = self.client.delete(f"/api/snapshots/{snap_id}")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["deleted"])
        r = self.client.post(f"/api/snapshots/{snap_id}/restore")
        self.assertEqual(r.status_code, 404)
        r = self.client.delete(f"/api/snapshots/{snap_id}")
        self.assertEqual(r.status_code, 404)


if __name__ == "__main__":
    unittest.main()
