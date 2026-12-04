"""Deterministic QPACK drill engine built on top of real pylsqpack.

One :class:`Session` is one simulated QPACK connection:

* a single ``pylsqpack.Encoder`` and ``pylsqpack.Decoder``;
* an *encoder stream* lane carrying the Set Dynamic Table Capacity instruction
  and per-header encoder updates;
* a *decoder feedback* lane carrying Section Acknowledgments;
* two independent hold/release gates on those lanes;
* a scheduler that sends the fixed sample batch in order.

The drill's encoder controller tracks, from feedback bytes actually delivered
to it, the set of dynamic-reference streams whose Section Ack has not been
seen.  ``potential_blocked = |dynamic_sent - acked|`` and the scheduler never
admits another dynamic-dependent stream while that reaches the round cap.

The receiver side is the real ``pylsqpack.Decoder``: a header block that
references dynamic entries whose encoder-stream instructions have not arrived
raises ``StreamBlocked``; after the encoder lane is pumped,
``feed_encoder`` reports the unblocked stream ids and ``resume_header``
completes the real decode.  Static-only blocks (the manifest, and the first
literal occurrence of the long headers) decode immediately.
"""

from __future__ import annotations

import copy
import itertools
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import pylsqpack

from . import qpack_wire as wire
from .samples import SAMPLES, Sample

# Version of the exported snapshot state format (bump on incompatible change).
STATE_VERSION = 1

# Stream lifecycle phases
PENDING = "pending"            # not encoded yet
WAIT_CAP = "wait_cap"           # controller budget denied (encoded or not)
SENT = "sent"                   # block handed to decoder, outcome pending
BLOCKED = "blocked"             # decoder raised StreamBlocked, waiting enc stream
DECODED = "decoded"             # real decode finished and headers verified
FAILED = "failed"


@dataclass
class Chunk:
    id: int
    channel: str  # "encoder" | "feedback"
    seq: int
    label: str
    data: bytes
    origin_sid: int | None
    parse: list[dict[str, Any]]
    delivered: bool = False
    delivery_tick: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "channel": self.channel,
            "seq": self.seq,
            "label": self.label,
            "bytes": len(self.data),
            "hex": self.data.hex(),
            "origin_sid": self.origin_sid,
            "delivered": self.delivered,
            "delivery_tick": self.delivery_tick,
            "parse": self.parse,
        }


@dataclass
class StreamRuntime:
    sample: Sample
    sid: int
    phase: str = PENDING
    send_order: int | None = None
    decode_order: int | None = None
    artifact_ready: bool = False
    block: bytes = b""
    enc_data: bytes = b""
    block_bytes: int = 0
    enc_update_bytes: int = 0
    feedback_bytes: int = 0
    uses_dynamic: bool | None = None
    block_structure: dict[str, Any] | None = None
    enc_structure: list[dict[str, Any]] | None = None
    block_hex: str = ""
    enc_hex: str = ""
    feedback_hex: str = ""
    decoded_headers: list[list[str]] | None = None
    verified: bool | None = None
    error: str | None = None
    was_blocked: bool = False
    was_cap_deferred: bool = False
    blocked_tick: int | None = None
    decoded_tick: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample.id,
            "sid": self.sid,
            "kind": self.sample.kind,
            "title": self.sample.title,
            "blurb": self.sample.blurb,
            "group": self.sample.group,
            "rank": self.sample.rank,
            "budget_expected": self.sample.budget_expected,
            "phase": self.phase,
            "send_order": self.send_order,
            "decode_order": self.decode_order,
            "raw_field_bytes": self.sample.raw_field_bytes,
            "http1_wire_bytes": self.sample.http1_wire_bytes,
            "block_bytes": self.block_bytes,
            "enc_update_bytes": self.enc_update_bytes,
            "feedback_bytes": self.feedback_bytes,
            "uses_dynamic": self.uses_dynamic,
            "block_hex": self.block_hex,
            "enc_hex": self.enc_hex,
            "feedback_hex": self.feedback_hex,
            "block_structure": self.block_structure,
            "enc_structure": self.enc_structure,
            "expected_headers": [[n, v] for n, v in self.sample.headers],
            "decoded_headers": self.decoded_headers,
            "verified": self.verified,
            "error": self.error,
            "was_blocked": self.was_blocked,
            "was_cap_deferred": self.was_cap_deferred,
            "blocked_tick": self.blocked_tick,
            "decoded_tick": self.decoded_tick,
        }


class Session:
    def __init__(
        self,
        cap: int = 2,
        hold_encoder: bool = True,
        hold_feedback: bool = False,
        table_capacity: int = 4096,
    ) -> None:
        if not 0 <= cap <= 16:
            raise ValueError("cap must be between 0 and 16")
        if not 64 <= table_capacity <= 65536:
            raise ValueError("table_capacity must be between 64 and 65536")

        self.id = uuid.uuid4().hex[:8]
        self.cap = cap
        self.table_capacity = table_capacity
        self.created_monotonic = time.monotonic()
        self.lock = threading.RLock()

        # Constructor-time gate states and the deterministic operation log.
        # Every public mutator (step / set_gate) appends one entry here while
        # holding ``self.lock``, so ``export_state`` always observes a boundary
        # between completed operations -- never half a step or half a gate
        # flip.  Replaying the log through the same public methods rebuilds an
        # independent pylsqpack connection in exactly this state.
        self.initial_hold_encoder = bool(hold_encoder)
        self.initial_hold_feedback = bool(hold_feedback)
        self.op_log: list[dict[str, Any]] = []
        self.restored_from: str | None = None

        # Real pylsqpack codec pair.  The round cap is wired into both sides
        # exactly like a QPACK settings exchange: the decoder's
        # SETTINGS_QPACK_MAX_BLOCKED_STREAMS and the encoder's applied setting.
        self.encoder = pylsqpack.Encoder()
        self.decoder = pylsqpack.Decoder(table_capacity, cap)
        tsu = self.encoder.apply_settings(table_capacity, cap)

        self.streams: dict[int, StreamRuntime] = {
            s.stream_id: StreamRuntime(sample=s, sid=s.stream_id) for s in SAMPLES
        }
        self.order: list[int] = [s.stream_id for s in SAMPLES]

        self.enc_gate_held = bool(hold_encoder)
        self.fb_gate_held = bool(hold_feedback)
        self.enc_queue: list[Chunk] = []
        self.fb_queue: list[Chunk] = []
        self.chunks: list[Chunk] = []

        self.tick = 0
        self.last_action = "created"
        self.events: list[dict[str, Any]] = []
        self.decode_order: list[int] = []
        self.acked_sids: set[int] = set()
        self.insert_count_ack = 0
        self.dynamic_sent: set[int] = set()
        self.max_potential = 0
        self.receiver_block_events = 0

        self._chunk_ids = itertools.count(1)
        self._enc_seq = 0
        self._fb_seq = 0
        self._event_ids = itertools.count(1)
        self._send_seq = 0

        self._add_event(
            "connection",
            f"模拟 QPACK 连接建立：解码端设置 MAX_BLOCKED_STREAMS={cap}、"
            f"动态表容量 {table_capacity}B；编码端 apply_settings 使用同一上限",
            level="info",
        )
        if tsu:
            try:
                tsu_parse = wire.parse_encoder_stream(tsu)
            except wire.WireParseError:
                tsu_parse = []
            ch = self._make_chunk(
                "encoder",
                "Set Dynamic Table Capacity（动态表容量通告）",
                tsu,
                origin_sid=None,
                parse=tsu_parse,
            )
            self.enc_queue.append(ch)
            self._add_event(
                "encoder",
                f"编码流产生首个指令 Set Dynamic Table Capacity={table_capacity}"
                f"（{len(tsu)}B：{tsu.hex()}）；编码流闸门当前"
                f"{'【扣住】，字节排队不下发' if self.enc_gate_held else '【放行】'}",
                level="enc",
            )

        # Initial channel state: an open gate drains immediately.
        if not self.enc_gate_held:
            self._pump_encoder()
        if not self.fb_gate_held:
            self._pump_feedback()

    # ------------------------------------------------------------------ utils
    def _add_event(
        self,
        channel: str,
        message: str,
        level: str = "info",
        **detail: Any,
    ) -> dict[str, Any]:
        ev = {
            "id": next(self._event_ids),
            "tick": self.tick,
            "elapsed_ms": int((time.monotonic() - self.created_monotonic) * 1000),
            "channel": channel,
            "level": level,
            "message": message,
        }
        if detail:
            ev["detail"] = detail
        self.events.append(ev)
        return ev

    def _make_chunk(
        self,
        channel: str,
        label: str,
        data: bytes,
        origin_sid: int | None,
        parse: list[dict[str, Any]] | None = None,
    ) -> Chunk:
        if channel == "encoder":
            self._enc_seq += 1
            seq = self._enc_seq
        else:
            self._fb_seq += 1
            seq = self._fb_seq
        ch = Chunk(
            id=next(self._chunk_ids),
            channel=channel,
            seq=seq,
            label=label,
            data=data,
            origin_sid=origin_sid,
            parse=parse or [],
        )
        self.chunks.append(ch)
        return ch

    @property
    def potential_blocked(self) -> int:
        """Encoder-controller view: transmitted dynamic streams without a
        Section Acknowledgment delivered through the feedback gate."""
        return len(self.dynamic_sent - self.acked_sids)

    def _record_potential(self) -> None:
        self.max_potential = max(self.max_potential, self.potential_blocked)

    # ------------------------------------------------------------------ gates
    def set_gate(self, channel: str, held: bool) -> dict[str, Any]:
        with self.lock:
            if channel == "encoder":
                changed = self.enc_gate_held != held
                self.enc_gate_held = held
                if changed:
                    queued = sum(len(c.data) for c in self.enc_queue)
                    self._add_event(
                        "gate",
                        f"编码流闸门 → {'扣住' if held else '放行'}；"
                        f"队列中尚有 {len(self.enc_queue)} 个块 / {queued}B",
                        level="gate",
                    )
                if not held:
                    self._pump_encoder()
            elif channel == "feedback":
                changed = self.fb_gate_held != held
                self.fb_gate_held = held
                if changed:
                    queued = sum(len(c.data) for c in self.fb_queue)
                    self._add_event(
                        "gate",
                        f"解码反馈闸门 → {'扣住' if held else '放行'}；"
                        f"队列中尚有 {len(self.fb_queue)} 个反馈块 / {queued}B",
                        level="gate",
                    )
                if not held:
                    self._pump_feedback()
            else:
                raise ValueError(f"unknown channel {channel!r}")
            self.op_log.append({"op": "gate", "channel": channel, "held": bool(held)})
            self.last_action = "gate"
            return self.snapshot()

    def _pump_encoder(self) -> None:
        """Deliver queued encoder-stream bytes to the real decoder and resume
        every stream pylsqpack reports as unblocked."""
        while self.enc_queue and not self.enc_gate_held:
            ch = self.enc_queue.pop(0)
            ch.delivered = True
            ch.delivery_tick = self.tick
            self._add_event(
                "encoder",
                f"编码流下发 #{ch.seq}「{ch.label}」{len(ch.data)}B"
                f"（{ch.data.hex()[:56]}{'…' if len(ch.data) > 28 else ''}）",
                level="enc",
                chunk_id=ch.id,
            )
            try:
                unblocked = self.decoder.feed_encoder(ch.data)
            except pylsqpack.EncoderStreamError as exc:
                self._add_event("encoder", f"编码流被 pylsqpack 拒绝：{exc}", level="error")
                raise
            if unblocked:
                self._add_event(
                    "decoder",
                    f"编码流处理完成，pylsqpack 报告解除阻塞的流：{unblocked}",
                    level="ok",
                    unblocked=list(unblocked),
                )
            for sid in unblocked:
                self._resume_stream(sid)
        # Resumed decodes may have produced feedback; drain it if the gate open.
        if not self.fb_gate_held and self.fb_queue:
            self._pump_feedback()

    def _pump_feedback(self) -> None:
        """Deliver queued decoder feedback to the real encoder and update the
        controller's acknowledgment accounting from the parsed instructions."""
        while self.fb_queue and not self.fb_gate_held:
            ch = self.fb_queue.pop(0)
            ch.delivered = True
            ch.delivery_tick = self.tick
            summary = wire.feedback_summary(ch.parse)
            self._add_event(
                "feedback",
                f"解码反馈送达编码端 #{ch.seq}（stream {ch.origin_sid}）"
                f"{len(ch.data)}B：{ch.data.hex()} → {summary}",
                level="ack",
                chunk_id=ch.id,
            )
            try:
                self.encoder.feed_decoder(ch.data)
            except pylsqpack.DecoderStreamError as exc:
                self._add_event("feedback", f"编码端拒绝反馈：{exc}", level="error")
                raise
            for ins in ch.parse:
                if ins["kind"] == "section_ack":
                    sid = ins["stream_id"]
                    self.acked_sids.add(sid)
                    rt = self.streams.get(sid)
                    self._add_event(
                        "cap",
                        f"编码端登记确认：stream {sid}"
                        f"（{rt.sample.id if rt else '?'}）的头块已解码；"
                        f"潜在阻塞流 {self.potential_blocked}/{self.cap}",
                        level="ack",
                        acked_sids=sorted(self.acked_sids),
                        potential=self.potential_blocked,
                    )
                    self._record_potential()
                elif ins["kind"] == "insert_count_increment":
                    self.insert_count_ack += ins["increment"]
                    self._add_event(
                        "cap",
                        f"编码端收到 Insert Count Increment +{ins['increment']}"
                        f"（累计 {self.insert_count_ack}）",
                        level="ack",
                    )
                elif ins["kind"] == "stream_cancellation":
                    self._add_event(
                        "feedback",
                        f"编码端收到 Stream Cancellation stream {ins['stream_id']}",
                        level="warn",
                    )

    # ------------------------------------------------------------- codec path
    def _classify_dynamic(self, block: bytes) -> bool:
        """Ground-truth dependency check with a throwaway decoder that has
        never seen the encoder stream.  ``StreamBlocked`` means the block
        references missing dynamic-table entries."""
        probe = pylsqpack.Decoder(self.table_capacity, 64)
        try:
            probe.feed_header(0, block)
            return False
        except pylsqpack.StreamBlocked:
            return True
        # Any other failure is a real malformed block and must surface.
        raise

    def _prepare(self, rt: StreamRuntime) -> None:
        """Run the real pylsqpack encoder for this sample and inspect output."""
        enc_data, block = self.encoder.encode(rt.sid, rt.sample.codec_headers())
        # NOTE: pylsqpack Encoder.encode returns (encoder_stream_data, block).
        rt.enc_data = enc_data
        rt.block = block
        rt.block_bytes = len(block)
        rt.enc_update_bytes = len(enc_data)
        rt.block_hex = block.hex()
        rt.enc_hex = enc_data.hex()
        try:
            rt.block_structure = wire.parse_header_block(block)
        except wire.WireParseError as exc:
            rt.block_structure = {"parse_error": str(exc)}
        try:
            rt.enc_structure = wire.parse_encoder_stream(enc_data) if enc_data else []
        except wire.WireParseError as exc:
            rt.enc_structure = [{"parse_error": str(exc)}]
        rt.uses_dynamic = self._classify_dynamic(block)
        rt.artifact_ready = True
        self._add_event(
            "encode",
            f"编码端编码 {rt.sample.id}（stream {rt.sid}）：头块 {len(block)}B"
            f"（{'含动态表引用' if rt.uses_dynamic else '不依赖动态表'}），"
            f"编码流表更新 {len(enc_data)}B",
            level="enc",
            sample_id=rt.sample.id,
            block_bytes=len(block),
            enc_bytes=len(enc_data),
            uses_dynamic=rt.uses_dynamic,
        )

    def _budget_available(self, rt: StreamRuntime) -> bool:
        if self.cap <= 0:
            # cap 0: the wired pylsqpack encoder is configured with
            # blocked_streams=0 and emits self-contained literal blocks; the
            # forecast for our batch agrees (verified by the oracle).
            return True
        if rt.artifact_ready and rt.uses_dynamic is False:
            return True
        return self.potential_blocked < self.cap

    def _transmit(self, rt: StreamRuntime) -> None:
        """Put the encoded artifacts on the simulated wire and hand the block
        to the session decoder."""
        self._send_seq += 1
        rt.send_order = self._send_seq
        rt.phase = SENT

        if rt.enc_data:
            try:
                enc_parse = wire.parse_encoder_stream(rt.enc_data)
            except wire.WireParseError:
                enc_parse = []
            ch = self._make_chunk(
                "encoder",
                f"{rt.sample.id} 表更新指令",
                rt.enc_data,
                origin_sid=rt.sid,
                parse=enc_parse,
            )
            self.enc_queue.append(ch)

        if rt.uses_dynamic:
            self.dynamic_sent.add(rt.sid)
        self._record_potential()

        # An open encoder lane carries the bytes immediately (including the
        # table updates produced by this very encode, before the block).
        if not self.enc_gate_held:
            self._pump_encoder()

        self._add_event(
            "stream",
            f"响应头块上线：{rt.sample.id} / stream {rt.sid}（发送序 #{rt.send_order}）"
            f"→ 接收端 pylsqpack.Decoder.feed_header",
            level="stream",
            sample_id=rt.sample.id,
            sid=rt.sid,
        )

        try:
            feedback, headers = self.decoder.feed_header(rt.sid, rt.block)
        except pylsqpack.StreamBlocked:
            rt.phase = BLOCKED
            rt.was_blocked = True
            rt.blocked_tick = self.tick
            self.receiver_block_events += 1
            self._add_event(
                "decoder",
                f"接收端解码 {rt.sample.id}（stream {rt.sid}）时抛出 StreamBlocked："
                f"头块引用的动态表项尚未经编码流送达 → 该流进入阻塞等待"
                f"（当前接收端阻塞流事件累计 {self.receiver_block_events}）",
                level="block",
                sample_id=rt.sample.id,
                sid=rt.sid,
                potential=self.potential_blocked,
                cap=self.cap,
            )
            return
        except Exception as exc:  # codec failure must be visible, not silent
            rt.phase = FAILED
            rt.error = f"{type(exc).__name__}: {exc}"
            self._add_event("decoder", f"{rt.sample.id} 解码失败：{rt.error}", level="error")
            raise

        self._on_decoded(rt, feedback, headers, resumed=False)

    def _resume_stream(self, sid: int) -> None:
        rt = self.streams.get(sid)
        if rt is None:
            return
        try:
            feedback, headers = self.decoder.resume_header(sid)
        except pylsqpack.StreamBlocked:
            rt.phase = BLOCKED
            self._add_event("decoder", f"stream {sid} resume 仍阻塞", level="warn")
            return
        except Exception as exc:
            rt.phase = FAILED
            rt.error = f"{type(exc).__name__}: {exc}"
            self._add_event("decoder", f"stream {sid} resume 失败：{rt.error}", level="error")
            raise
        self._on_decoded(rt, feedback, headers, resumed=True)

    def _on_decoded(
        self,
        rt: StreamRuntime,
        feedback: bytes,
        headers: list[tuple[bytes, bytes]],
        resumed: bool,
    ) -> None:
        decoded = [[k.decode("utf-8", "replace"), v.decode("utf-8", "replace")] for k, v in headers]
        rt.decoded_headers = decoded
        rt.feedback_bytes = len(feedback)
        rt.feedback_hex = feedback.hex()
        rt.decode_order = len(self.decode_order) + 1
        rt.phase = DECODED
        rt.decoded_tick = self.tick
        self.decode_order.append(rt.sid)

        expected = [[n, v] for n, v in rt.sample.headers]
        rt.verified = decoded == expected

        if feedback:
            try:
                fb_parse = wire.parse_feedback(feedback)
            except wire.WireParseError:
                fb_parse = []
            ch = self._make_chunk(
                "feedback",
                f"{rt.sample.id} 的 Section Acknowledgment",
                feedback,
                origin_sid=rt.sid,
                parse=fb_parse,
            )
            self.fb_queue.append(ch)
            self._add_event(
                "decoder",
                f"接收端{'续解' if resumed else '解出'} {rt.sample.id}"
                f"（stream {rt.sid}）：解码顺序 #{rt.decode_order}，"
                f"{len(decoded)} 个头，响应头核对 {'✓ 完全一致' if rt.verified else '✗ 不一致'}；"
                f"生成反馈 {len(feedback)}B（{feedback.hex()}），反馈流"
                f"{'【扣住】排队' if self.fb_gate_held else '【放行】立即回送编码端'}",
                level="ok" if rt.verified else "error",
                sample_id=rt.sample.id,
                decode_order=rt.decode_order,
                verified=rt.verified,
                feedback_hex=feedback.hex(),
            )
            if not self.fb_gate_held:
                self._pump_feedback()
        else:
            self._add_event(
                "decoder",
                f"接收端解出 {rt.sample.id}（stream {rt.sid}）：解码顺序 #{rt.decode_order}，"
                f"{len(decoded)} 个头，响应头核对 {'✓ 完全一致' if rt.verified else '✗ 不一致'}；"
                f"该块不引用动态表，pylsqpack 未产生 Section Ack 反馈",
                level="ok" if rt.verified else "error",
                sample_id=rt.sample.id,
                decode_order=rt.decode_order,
                verified=rt.verified,
            )

        if not rt.verified:
            self._add_event(
                "verify",
                f"{rt.sample.id} 解出的响应头与样例定义不一致，请检查编解码",
                level="error",
                expected=expected,
                decoded=decoded,
            )

    # --------------------------------------------------------------- scheduler
    def step(self) -> dict[str, Any]:
        """Advance the simulation by one scheduling iteration.

        Open lanes are drained first; then the earliest sample that can make
        progress is prepared/admitted/transmitted (or parked by the cap).
        """
        with self.lock:
            self.tick += 1
            if not self.enc_gate_held:
                self._pump_encoder()
            if not self.fb_gate_held:
                self._pump_feedback()

            action = self._schedule_one()
            self.last_action = action or "idle"
            self._record_potential()
            self.op_log.append({"op": "step"})
            return self.snapshot()

    def _schedule_one(self) -> str | None:
        for sid in self.order:
            rt = self.streams[sid]
            if rt.phase in (DECODED, FAILED, BLOCKED, SENT):
                # BLOCKED/SENT are resolved only by lane pumps / decoder calls.
                continue

            if rt.phase == WAIT_CAP:
                if not self._budget_available(rt):
                    continue  # still no budget; let later independent samples go
                if not rt.artifact_ready:
                    self._prepare(rt)
                self._transmit(rt)
                return "released_from_cap"

            # PENDING
            if rt.sample.budget_expected and self.cap > 0 and self.potential_blocked >= self.cap:
                rt.phase = WAIT_CAP
                rt.was_cap_deferred = True
                self._add_event(
                    "cap",
                    f"编码端流控拦截 {rt.sample.id}（{rt.sample.title}）："
                    f"它属于重复长头组、预期引用动态表；当前按已收到的确认计算"
                    f"潜在阻塞流 = {self.potential_blocked}/{self.cap}，已达上限。"
                    f"该流暂不编码发送，在编码端等待 Section Ack 释放名额",
                    level="cap",
                    sample_id=rt.sample.id,
                    potential=self.potential_blocked,
                    cap=self.cap,
                    acked=sorted(self.acked_sids),
                )
                return "cap_deferred"

            self._prepare(rt)

            # Defensive actual-byte admission (normally agrees with forecast).
            if rt.uses_dynamic and self.cap > 0 and self.potential_blocked >= self.cap:
                rt.phase = WAIT_CAP
                rt.was_cap_deferred = True
                self._add_event(
                    "cap",
                    f"{rt.sample.id} 实际头块确认含动态引用，但预算已满 "
                    f"{self.potential_blocked}/{self.cap}，改为排队等待",
                    level="cap",
                    sample_id=rt.sample.id,
                )
                return "cap_deferred"

            self._transmit(rt)
            if rt.phase == BLOCKED:
                return "sent_blocked"
            return "launched"
        return None

    def run_until_idle(self, max_steps: int = 64) -> dict[str, Any]:
        for _ in range(max_steps):
            self.step()
            if self.last_action == "idle":
                break
        return self.snapshot()

    # ---------------------------------------------------- save / restore
    def export_state(self) -> dict[str, Any]:
        """Capture everything needed to rebuild this exact round later.

        The export runs under the session lock, so it always observes a
        boundary between two completed operations -- never the middle of a
        ``step`` or a ``set_gate`` call.  The state is the constructor
        arguments plus the deterministic operation log; it contains no
        pylsqpack objects and is JSON-serializable.
        """
        with self.lock:
            return {
                "version": STATE_VERSION,
                "cap": self.cap,
                "table_capacity": self.table_capacity,
                "hold_encoder": self.initial_hold_encoder,
                "hold_feedback": self.initial_hold_feedback,
                "ops": copy.deepcopy(self.op_log),
            }

    def export_state_with_snapshot(self) -> tuple[dict[str, Any], dict[str, Any]]:
        """``export_state`` plus a display snapshot taken under the same lock
        acquisition, so a saved record's summary can never disagree with the
        replayable state by an interleaved step."""
        with self.lock:
            return self.export_state(), self.snapshot()

    @classmethod
    def restore(cls, state: dict[str, Any], restored_from: str | None = None) -> "Session":
        """Rebuild an independent simulated connection from an exported state.

        A brand-new pylsqpack Encoder/Decoder pair is created and every
        recorded operation is replayed through the public ``step`` /
        ``set_gate`` methods, so the restored round genuinely re-derives the
        saved moment: streams blocked inside pylsqpack, the encoder-side ack
        accounting and byte statistics, and the table updates / feedback
        chunks still detained in the gate queues.  The new session shares
        nothing with the original round; any validation or codec failure
        raises before a half-built session can escape.
        """
        if not isinstance(state, dict):
            raise ValueError("snapshot state must be an object")
        if state.get("version") != STATE_VERSION:
            raise ValueError(
                f"unsupported snapshot state version {state.get('version')!r}"
            )
        try:
            cap = int(state["cap"])
            table_capacity = int(state["table_capacity"])
            hold_encoder = bool(state["hold_encoder"])
            hold_feedback = bool(state["hold_feedback"])
            ops = state["ops"]
        except (KeyError, TypeError) as exc:
            raise ValueError(f"snapshot state is missing fields: {exc}") from exc
        if not isinstance(ops, list):
            raise ValueError("snapshot state ops must be a list")

        # Constructor validation (cap / table_capacity ranges) happens here.
        sess = cls(
            cap=cap,
            hold_encoder=hold_encoder,
            hold_feedback=hold_feedback,
            table_capacity=table_capacity,
        )
        for i, op in enumerate(ops):
            if not isinstance(op, dict):
                raise ValueError(f"snapshot op #{i} is not an object: {op!r}")
            kind = op.get("op")
            if kind == "step":
                sess.step()
            elif kind == "gate":
                channel = op.get("channel")
                if channel not in ("encoder", "feedback"):
                    raise ValueError(f"snapshot op #{i} has unknown channel {channel!r}")
                sess.set_gate(channel, bool(op.get("held")))
            else:
                raise ValueError(f"snapshot op #{i} has unknown kind {kind!r}")
        sess.restored_from = restored_from
        if restored_from:
            sess._add_event(
                "connection",
                f"本轮由已保存的演练现场 {restored_from} 恢复：新建独立 pylsqpack "
                f"连接并重放 {len(ops)} 个操作，阻塞流、已收确认、闸门队列与字节"
                f"统计均按保存时刻重建；后续操作不影响已保存的进度",
                level="info",
                restored_from=restored_from,
            )
        return sess

    # -------------------------------------------------------------- snapshot
    def _stats(self) -> dict[str, Any]:
        block_bytes = sum(rt.block_bytes for rt in self.streams.values())
        table_update_bytes = sum(rt.enc_update_bytes for rt in self.streams.values())
        settings_bytes = sum(
            len(c.data) for c in self.chunks if c.channel == "encoder" and c.origin_sid is None
        )
        feedback_bytes = sum(rt.feedback_bytes for rt in self.streams.values())
        raw_field = sum(s.raw_field_bytes for s in SAMPLES)
        raw_wire = sum(s.http1_wire_bytes for s in SAMPLES)
        qpack_total = block_bytes + table_update_bytes + settings_bytes + feedback_bytes
        return {
            "raw_field_bytes": raw_field,
            "raw_http1_wire_bytes": raw_wire,
            "header_block_bytes": block_bytes,
            "table_update_bytes": table_update_bytes,
            "settings_bytes": settings_bytes,
            "feedback_bytes": feedback_bytes,
            "encoder_stream_bytes": table_update_bytes + settings_bytes,
            "qpack_total_bytes": qpack_total,
            "saved_field_bytes": raw_field - qpack_total,
            "saved_wire_bytes": raw_wire - qpack_total,
            "saving_pct_vs_field": round(100 * (raw_field - qpack_total) / raw_field, 1),
            "saving_pct_vs_wire": round(100 * (raw_wire - qpack_total) / raw_wire, 1),
            "encoder_delivered_bytes": sum(
                len(c.data) for c in self.chunks if c.channel == "encoder" and c.delivered
            ),
            "feedback_delivered_bytes": sum(
                len(c.data) for c in self.chunks if c.channel == "feedback" and c.delivered
            ),
        }

    def status(self) -> str:
        if all(rt.phase in (DECODED, FAILED) for rt in self.streams.values()):
            return "done"
        if self.tick == 0 and self._send_seq == 0:
            return "ready"
        if self.last_action == "idle":
            return "settled"
        return "active"

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            enc_q_bytes = sum(len(c.data) for c in self.enc_queue)
            fb_q_bytes = sum(len(c.data) for c in self.fb_queue)
            return {
                "id": self.id,
                "cap": self.cap,
                "table_capacity": self.table_capacity,
                "tick": self.tick,
                "status": self.status(),
                "last_action": self.last_action,
                "restored_from": self.restored_from,
                "ops_count": len(self.op_log),
                "potential_blocked": self.potential_blocked,
                "max_potential": self.max_potential,
                "acked_sids": sorted(self.acked_sids),
                "insert_count_ack": self.insert_count_ack,
                "dynamic_sent_sids": sorted(self.dynamic_sent),
                "decode_order": list(self.decode_order),
                "decode_order_ids": [self.streams[sid].sample.id for sid in self.decode_order],
                "gates": {
                    "encoder": {
                        "held": self.enc_gate_held,
                        "queue_chunks": len(self.enc_queue),
                        "queue_bytes": enc_q_bytes,
                    },
                    "feedback": {
                        "held": self.fb_gate_held,
                        "queue_chunks": len(self.fb_queue),
                        "queue_bytes": fb_q_bytes,
                    },
                },
                "streams": [self.streams[sid].to_dict() for sid in self.order],
                "order": list(self.order),
                "chunks": [c.to_dict() for c in self.chunks],
                "events": list(self.events),
                "stats": self._stats(),
                "all_verified": all(
                    rt.verified is True for rt in self.streams.values() if rt.phase == DECODED
                )
                and all(rt.phase == DECODED for rt in self.streams.values()),
                "receiver_blocked_sids": [
                    sid for sid in self.order if self.streams[sid].was_blocked
                ],
                "cap_deferred_ids": [
                    self.streams[sid].sample.id
                    for sid in self.order
                    if self.streams[sid].was_cap_deferred
                ],
            }
