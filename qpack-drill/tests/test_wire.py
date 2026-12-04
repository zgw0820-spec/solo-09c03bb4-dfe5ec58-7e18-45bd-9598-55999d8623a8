import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pylsqpack  # noqa: E402

from app import qpack_wire as wire  # noqa: E402
from app.samples import SAMPLES  # noqa: E402


class FeedbackParserTest(unittest.TestCase):
    def test_ack_vectors_from_pylsqpack(self):
        # Stream 3 ack observed from the real decoder: 0x83
        self.assertEqual(wire.parse_feedback(bytes.fromhex("83")),
                         [{"kind": "section_ack", "stream_id": 3}])
        # Stream 0 ack: 0x80
        self.assertEqual(wire.parse_feedback(bytes.fromhex("80")),
                         [{"kind": "section_ack", "stream_id": 0}])
        # Stream 4 cancellation: 0x44 (upstream pylsqpack test vector)
        self.assertEqual(wire.parse_feedback(bytes.fromhex("44")),
                         [{"kind": "stream_cancellation", "stream_id": 4}])
        # Max stream id cancellation vector from upstream tests
        ins = wire.parse_feedback(bytes.fromhex("7fc0ffffffffffffff3f"))
        self.assertEqual(ins[0]["kind"], "stream_cancellation")
        self.assertEqual(ins[0]["stream_id"], 2**62 - 1)

    def test_insert_count_increment(self):
        ins = wire.parse_feedback(b"\x05")  # top bits 00, prefix value 5
        self.assertEqual(ins, [{"kind": "insert_count_increment", "increment": 5}])

    def test_concatenated_feedback(self):
        data = bytes.fromhex("8385")  # acks for streams 3 and 5
        ins = wire.parse_feedback(data)
        self.assertEqual([i["stream_id"] for i in ins], [3, 5])


class BlockParserOracleTest(unittest.TestCase):
    """The structural parser must agree with the real decoder's blocking
    verdict and consume every byte of every pylsqpack-produced block."""

    def _oracle_dynamic(self, block: bytes) -> bool:
        probe = pylsqpack.Decoder(4096, 64)
        try:
            probe.feed_header(0, block)
            return False
        except pylsqpack.StreamBlocked:
            return True

    def test_all_sample_artifacts_across_caps(self):
        for cap in [0, 1, 2, 3, 4]:
            enc = pylsqpack.Encoder()
            enc.apply_settings(4096, cap)
            for sample in SAMPLES:
                enc_data, block = enc.encode(sample.stream_id, sample.codec_headers())
                info = wire.parse_header_block(block)
                self.assertEqual(info["consumed"], len(block),
                                 f"cap={cap} {sample.id}: parser did not consume block")
                self.assertEqual(len(info["representations"]), len(sample.headers),
                                 f"cap={cap} {sample.id}: representation count")
                oracle = self._oracle_dynamic(block)
                self.assertEqual(info["uses_dynamic"], oracle,
                                 f"cap={cap} {sample.id}: dynamic flag mismatch")
                if enc_data:
                    insts = wire.parse_encoder_stream(enc_data)
                    self.assertTrue(insts, f"cap={cap} {sample.id}: no enc instructions parsed")

    def test_known_static_labels(self):
        # M block starts with 0xd9 -> ls-qpack zero-based static[25] = :status 200
        enc = pylsqpack.Encoder()
        enc.apply_settings(4096, 2)
        m = SAMPLES[-1]
        _, block = enc.encode(m.stream_id, m.codec_headers())
        info = wire.parse_header_block(block)
        first = info["representations"][0]
        self.assertEqual(first["kind"], "indexed_static")
        self.assertEqual(first["index"], 25)
        self.assertIn(":status", first["label"])
        self.assertIn("200", first["label"])


if __name__ == "__main__":
    unittest.main()
