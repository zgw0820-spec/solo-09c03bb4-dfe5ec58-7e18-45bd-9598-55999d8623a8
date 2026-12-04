import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.qpack_engine import Session  # noqa: E402
from app.scenarios import run_comparison, run_script  # noqa: E402


class EncoderHoldScenarioTest(unittest.TestCase):
    """Default guided script: encoder lane detained from the start."""

    def setUp(self):
        self.s = Session(cap=2, hold_encoder=True, hold_feedback=False)

    def test_mid_state_blocking_and_cap(self):
        self.s.run_until_idle()
        snap = self.s.snapshot()
        self.assertEqual(snap["status"], "settled")
        # D1 (self-contained literal) and M (static-only) decoded first.
        self.assertEqual(snap["decode_order_ids"], ["D1", "M"])
        # D2/D3 reference table entries whose encoder bytes are detained.
        self.assertEqual(snap["receiver_blocked_sids"], [3, 5])
        self.assertEqual(
            {sid: self.s.streams[sid].phase for sid in (3, 5)},
            {3: "blocked", 5: "blocked"},
        )
        # D4 would be the third dynamic stream -> controller parks it at cap 2.
        self.assertEqual(snap["cap_deferred_ids"], ["D4"])
        self.assertEqual(snap["potential_blocked"], 2)
        self.assertLessEqual(snap["max_potential"], 2)
        # The detained encoder lane holds settings + D2 table update.
        self.assertGreaterEqual(snap["gates"]["encoder"]["queue_bytes"], 550)
        # No acks have reached the encoder controller yet.
        self.assertEqual(snap["acked_sids"], [])

    def test_release_encoder_then_continuation(self):
        self.s.run_until_idle()
        snap = self.s.set_gate("encoder", False)
        # Pumping the encoder lane resumes D2/D3; their acks flow on the open
        # feedback lane and are registered immediately.
        self.assertEqual(snap["decode_order_ids"], ["D1", "M", "D2", "D3"])
        self.assertEqual(snap["potential_blocked"], 0)
        self.assertEqual(set(snap["acked_sids"]), {3, 5})
        for sid in (1, 9, 3, 5):
            self.assertTrue(self.s.streams[sid].verified)

        self.s.run_until_idle()
        snap = self.s.snapshot()
        self.assertEqual(snap["status"], "done")
        self.assertEqual(snap["decode_order_ids"], ["D1", "M", "D2", "D3", "D4"])
        self.assertTrue(snap["all_verified"])
        self.assertEqual(snap["potential_blocked"], 0)
        # Exact measured wire footprint for this fixed batch at cap>=1.
        st = snap["stats"]
        self.assertEqual(st["header_block_bytes"], 605)
        self.assertEqual(st["table_update_bytes"], 548)
        self.assertEqual(st["settings_bytes"], 3)
        self.assertEqual(st["feedback_bytes"], 3)
        self.assertEqual(st["qpack_total_bytes"], 1159)
        self.assertEqual(st["raw_field_bytes"], 3172)
        self.assertAlmostEqual(st["saving_pct_vs_field"], 63.5, places=1)
        # Per-stream byte split matches the real pylsqpack strategy.
        by_id = {s["sample_id"]: s for s in snap["streams"]}
        self.assertEqual((by_id["D1"]["block_bytes"], by_id["D1"]["enc_update_bytes"]), (559, 0))
        self.assertEqual((by_id["D2"]["block_bytes"], by_id["D2"]["enc_update_bytes"]), (12, 548))
        self.assertEqual((by_id["D3"]["block_bytes"], by_id["D3"]["enc_update_bytes"]), (12, 0))
        self.assertEqual((by_id["D4"]["block_bytes"], by_id["D4"]["enc_update_bytes"]), (12, 0))
        self.assertEqual((by_id["M"]["block_bytes"], by_id["M"]["enc_update_bytes"]), (10, 0))


class FeedbackHoldScenarioTest(unittest.TestCase):
    def test_feedback_hold_stales_ack_accounting(self):
        s = Session(cap=2, hold_encoder=False, hold_feedback=True)
        s.run_until_idle()
        snap = s.snapshot()
        # Receiver decoded D1/D2/D3/M with the encoder lane open...
        self.assertEqual(snap["decode_order_ids"], ["D1", "D2", "D3", "M"])
        self.assertEqual(snap["receiver_blocked_sids"], [])
        # ...but the two Section Acks are detained, so the encoder controller
        # still counts two potential blocked streams and parks D4.
        self.assertEqual(snap["potential_blocked"], 2)
        self.assertEqual(snap["gates"]["feedback"]["queue_bytes"], 2)
        self.assertEqual(snap["cap_deferred_ids"], ["D4"])
        self.assertTrue(s.streams[3].verified and s.streams[5].verified)

        snap = s.set_gate("feedback", False)
        self.assertEqual(snap["potential_blocked"], 0)
        self.assertEqual(set(snap["acked_sids"]), {3, 5})
        s.run_until_idle()
        snap = s.snapshot()
        self.assertEqual(snap["status"], "done")
        self.assertEqual(snap["decode_order_ids"], ["D1", "D2", "D3", "M", "D4"])
        self.assertTrue(snap["all_verified"])


class CapZeroTest(unittest.TestCase):
    def test_cap_zero_uses_self_contained_blocks(self):
        result = run_script(0, "encoder_hold")
        row = result["final"]
        self.assertTrue(row["all_verified"])
        self.assertEqual(row["receiver_blocked_ids"], [])
        self.assertEqual(row["cap_deferred_ids"], [])
        self.assertEqual(row["max_potential"], 0)
        # Every download block is the 559B literal form; no 12B ref blocks.
        blocks = {s["id"]: s["block_bytes"] for s in row["stream_bytes"]}
        self.assertEqual(blocks, {"D1": 559, "D2": 559, "D3": 559, "D4": 559, "M": 10})


class ComparisonMatrixTest(unittest.TestCase):
    def test_all_caps_and_scripts_complete_verified_within_cap(self):
        rows = run_comparison([0, 1, 2, 3, 4], "both")
        self.assertEqual(len(rows), 10)
        for row in rows:
            self.assertTrue(row["all_verified"], f"cap={row['cap']} script={row['script']}")
            self.assertEqual(len(row["decode_order_ids"]), 5)
            self.assertEqual(sorted(row["decode_order_ids"]), ["D1", "D2", "D3", "D4", "M"])
            self.assertLessEqual(row["max_potential"], max(row["cap"], 0))
            if row["cap"] == 0:
                self.assertEqual(row["header_block_bytes"], 2246)
            else:
                # Once the connection drains, the same batch converges to the
                # same real byte footprint regardless of the cap.
                self.assertEqual(row["header_block_bytes"], 605)
                self.assertEqual(row["table_update_bytes"], 548)

    def test_cap_shapes_mid_blocking(self):
        enc_rows = {r["cap"]: r for r in run_comparison([1, 2, 3, 4], "encoder_hold")}
        self.assertEqual(enc_rows[1]["receiver_blocked_ids"], ["D2"])
        self.assertEqual(enc_rows[1]["cap_deferred_ids"], ["D3", "D4"])
        self.assertEqual(enc_rows[2]["receiver_blocked_ids"], ["D2", "D3"])
        self.assertEqual(enc_rows[2]["cap_deferred_ids"], ["D4"])
        self.assertEqual(enc_rows[3]["receiver_blocked_ids"], ["D2", "D3", "D4"])
        self.assertEqual(enc_rows[3]["cap_deferred_ids"], [])
        self.assertEqual(enc_rows[4]["receiver_blocked_ids"], ["D2", "D3", "D4"])


class InvariantTest(unittest.TestCase):
    def test_cap_invariant_under_arbitrary_gate_toggles(self):
        # Drive a session with interleaved gate toggles; the controller's
        # potential count must never exceed the cap at any snapshot.
        s = Session(cap=2, hold_encoder=True, hold_feedback=True)
        for _ in range(3):
            s.step()
            self.assertLessEqual(s.potential_blocked, 2)
        s.set_gate("feedback", False)  # nothing queued yet for feedback? fb empty
        for _ in range(3):
            s.step()
            self.assertLessEqual(s.potential_blocked, 2)
        s.set_gate("encoder", False)
        self.assertLessEqual(s.potential_blocked, 2)
        s.run_until_idle()
        self.assertTrue(s.snapshot()["all_verified"])


if __name__ == "__main__":
    unittest.main()
