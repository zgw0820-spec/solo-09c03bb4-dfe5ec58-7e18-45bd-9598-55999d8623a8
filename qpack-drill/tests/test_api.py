import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402
from app.samples import MANIFEST_BODY  # noqa: E402


class ApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)

    def test_health_and_samples(self):
        r = self.client.get("/api/health")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["ok"])
        self.assertIn("pylsqpack", r.json()["codec"])

        r = self.client.get("/api/samples")
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual([s["id"] for s in data["samples"]], ["D1", "D2", "D3", "D4", "M"])
        self.assertEqual(data["totals"]["raw_field_bytes"], 3172)

    def test_manifest_matches_content_length(self):
        r = self.client.get("/api/manifest")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers["content-type"].split(";")[0], "application/json")
        self.assertEqual(int(r.headers["content-length"]), len(MANIFEST_BODY))
        self.assertEqual(r.json()["artifacts"][0]["size"], 184320)

    def test_index_and_static(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("QPACK", r.text)
        r = self.client.get("/static/app.js")
        self.assertEqual(r.status_code, 200)
        self.assertIn("guidedDemo", r.text)
        r = self.client.get("/static/styles.css")
        self.assertEqual(r.status_code, 200)

    def test_full_interactive_flow_over_http(self):
        r = self.client.post("/api/sessions", json={"cap": 2, "hold_encoder": True, "hold_feedback": False})
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        sid = s["id"]
        self.assertTrue(s["gates"]["encoder"]["held"])

        # First step sends D1 (self-contained literal) and decodes immediately.
        r = self.client.post(f"/api/sessions/{sid}/step")
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        self.assertEqual(s["decode_order_ids"], ["D1"])
        self.assertEqual(s["streams"][0]["phase"], "decoded")

        # Run to the settled mid-state (D2/D3 blocked, D4 capped, M decoded).
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        self.assertEqual(s["status"], "settled")
        self.assertEqual(s["decode_order_ids"], ["D1", "M"])
        self.assertEqual(s["receiver_blocked_sids"], [3, 5])
        self.assertEqual(s["cap_deferred_ids"], ["D4"])

        # Release encoder lane through the gate endpoint.
        r = self.client.post(f"/api/sessions/{sid}/gate", json={"channel": "encoder", "held": False})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["decode_order_ids"], ["D1", "M", "D2", "D3"])

        # Drain D4.
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        self.assertEqual(s["status"], "done")
        self.assertEqual(s["decode_order_ids"], ["D1", "M", "D2", "D3", "D4"])
        self.assertTrue(s["all_verified"])

        r = self.client.get(f"/api/sessions/{sid}")
        self.assertEqual(r.status_code, 200)

    def test_gate_feedback_flow(self):
        r = self.client.post("/api/sessions", json={"cap": 2, "hold_encoder": False, "hold_feedback": True})
        sid = r.json()["id"]
        r = self.client.post(f"/api/sessions/{sid}/run")
        s = r.json()
        self.assertEqual(s["cap_deferred_ids"], ["D4"])
        self.assertEqual(s["gates"]["feedback"]["queue_bytes"], 2)
        r = self.client.post(f"/api/sessions/{sid}/gate", json={"channel": "feedback", "held": False})
        self.assertEqual(r.json()["potential_blocked"], 0)
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertTrue(r.json()["all_verified"])

    def test_compare_endpoint(self):
        r = self.client.get("/api/compare?caps=0,1,2&script=encoder_hold")
        self.assertEqual(r.status_code, 200, r.text)
        rows = r.json()["rows"]
        self.assertEqual([row["cap"] for row in rows], [0, 1, 2])
        for row in rows:
            self.assertTrue(row["all_verified"])

        r = self.client.get("/api/compare?caps=99")
        self.assertEqual(r.status_code, 400)

    def test_unknown_session_404(self):
        self.assertEqual(self.client.get("/api/sessions/nope").status_code, 404)
        self.assertEqual(
            self.client.post("/api/sessions/nope/step").status_code, 404
        )


if __name__ == "__main__":
    unittest.main()
