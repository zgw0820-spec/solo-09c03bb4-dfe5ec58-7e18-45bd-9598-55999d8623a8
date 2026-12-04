"""The fixed sample batch used by every drill round.

Same batch for every cap so rounds are directly comparable:

* D1..D4 -- four artifact-download responses on one QPACK connection.  They
  carry the same set of ten long headers (repeated across downloads).  ls-qpack
  encodes the first occurrence as a self-contained literal block; the second
  occurrence produces dynamic-table insert instructions on the encoder stream
  plus a tiny reference block, and later repeats reference the table.
* M -- one manifest response with short headers that the static table / plain
  literals can satisfy, so it never depends on the dynamic table and decodes
  even while download streams are blocked.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

SHA256 = "9f2c7a1e4b6d4f08a3c5e2d91b7f0468a2c3d5e7f90123456789abcdef012345"
ARTIFACT_ID = "gsb-solo-baseline-4e6b0859-466e-42dc-9e21-196caad690bc"
STORAGE_URI = (
    "https://gw-artifacts.internal.example/gsb/solo-baseline-4e6b0859/"
    "4e6b0859-466e-42dc-9e21-196caad690bc/archive-v1.tar.gz"
    "?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    "&X-Amz-Credential=gw%2F20261204%2Fcn-east-1%2Fs3%2Faws4_request"
    "&X-Amz-Signature=8d3f9a1c7e5b2d4f6089a1c3e7b5d9f20468ac13579bde2468fa0c13579bde24"
)

# The manifest payload is also served by FastAPI at /api/manifest so the
# ``content-length`` header below matches a real response body.
MANIFEST_OBJECT = {
    "gateway": "internal-artifact-gateway",
    "service": "qpack-drill",
    "round": "solo-baseline-4e6b0859",
    "generated_at": "2026-12-04T03:00:00Z",
    "artifacts": [
        {
            "id": ARTIFACT_ID,
            "name": "archive-v1.tar.gz",
            "size": 184320,
            "sha256": SHA256,
            "replica_set": ["replica-cn-east-1a", "replica-cn-east-1b", "replica-cn-north-2a"],
        }
    ],
}
MANIFEST_BODY: bytes = json.dumps(MANIFEST_OBJECT, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

DOWNLOAD_HEADERS: list[tuple[str, str]] = [
    (":status", "200"),
    ("content-type", "application/vnd.artifact+tar.gz"),
    ("content-length", "184320"),
    ("x-artifact-id", ARTIFACT_ID),
    ("x-artifact-sha256", SHA256),
    ("x-artifact-storage-uri", STORAGE_URI),
    ("x-gateway-route", "artifact-gateway/cn-east-1/edge-07"),
    ("x-gateway-trace-id", "4f8a2c1d9b6e4f0a8c3d7e2b1a0f9c55"),
    ("x-replica-set", "replica-cn-east-1a,replica-cn-east-1b,replica-cn-north-2a"),
    ("x-cache-key", "/artifacts/gsb/solo-baseline-4e6b0859/archive-v1.tar.gz"),
]

MANIFEST_HEADERS: list[tuple[str, str]] = [
    (":status", "200"),
    ("content-type", "application/json"),
    ("cache-control", "no-store"),
    ("content-length", str(len(MANIFEST_BODY))),
]


@dataclass(frozen=True)
class Sample:
    id: str
    stream_id: int
    kind: str  # "download" | "manifest"
    title: str
    blurb: str
    headers: tuple[tuple[str, str], ...]
    group: str | None = None
    rank: int = 0
    # Controller forecast: a repeat-rank >= 1 download is encoded with dynamic
    # references by pylsqpack once the round cap allows risk.  The engine
    # still verifies the real block with a decoder oracle before accounting.
    budget_expected: bool = False

    @property
    def raw_field_bytes(self) -> int:
        return sum(len(n.encode("utf-8")) + len(v.encode("utf-8")) for n, v in self.headers)

    @property
    def http1_wire_bytes(self) -> int:
        # Simulated HTTP/1.x field line: ``name: value\r\n``.
        return sum(
            len(n.encode("utf-8")) + len(v.encode("utf-8")) + 4 for n, v in self.headers
        )

    def codec_headers(self) -> list[tuple[bytes, bytes]]:
        return [(n.encode("utf-8"), v.encode("utf-8")) for n, v in self.headers]


def _build_samples() -> list[Sample]:
    samples: list[Sample] = []
    download_sids = [1, 3, 5, 7]  # client-initiated bidirectional stream IDs
    for rank, sid in enumerate(download_sids):
        if rank == 0:
            title = "下载响应 D1（长头首次出现）"
            blurb = "pylsqpack 把这组 10 个长头写成自包含字面量块，编码流不产生表更新，不依赖动态表。"
            budget = False
        else:
            title = f"下载响应 D{rank + 1}（重复长头 #{rank + 1}）"
            blurb = "相同长头再次出现：表更新指令走编码流，头块只剩动态表引用，缺表项时接收端会阻塞。"
            budget = True
        samples.append(
            Sample(
                id=f"D{rank + 1}",
                stream_id=sid,
                kind="download",
                title=title,
                blurb=blurb,
                headers=tuple(DOWNLOAD_HEADERS),
                group="long-download-headers",
                rank=rank,
                budget_expected=budget,
            )
        )
    samples.append(
        Sample(
            id="M",
            stream_id=9,
            kind="manifest",
            title="清单响应 M（不依赖动态表）",
            blurb="4 个短头全部可由静态表/字面量满足，任何时刻都能独立解码，用于对照。",
            headers=tuple(MANIFEST_HEADERS),
            group=None,
            rank=0,
            budget_expected=False,
        )
    )
    return samples


SAMPLES: list[Sample] = _build_samples()

TOTAL_RAW_FIELD_BYTES = sum(s.raw_field_bytes for s in SAMPLES)
TOTAL_HTTP1_WIRE_BYTES = sum(s.http1_wire_bytes for s in SAMPLES)
