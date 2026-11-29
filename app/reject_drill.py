"""拒收演练（rejection drill）：两份 256 KiB 样例、同一 QUIC 连接、各一条流。

场景（诊断文件被服务端拒收后，采集器仍要把另一份传完）：

* 两份 256 KiB 样例（每份 16 个 16 KiB 正文块）经**原路 A** 实传，在**同一个
  QUIC 连接内各用一条双向流**（f1 / f2），另有一条控制流仅用于演练编排；
* 两条正文流共用一个在途额度窗口 ``InFlightWindow``（2～8 块）。正文块交给
  QUIC 时 ``acquire`` 占用额度，客户端收到该块对应的“写盘确认（ACK）”时
  ``release`` 释放额度；
* 第一份 f1 先把窗口占满。服务端把 f1 首块写盘但**暂扣 ACK**，第二块模拟
  写盘失败、经 QUIC 在同一条流上回报拒收（reject），并立即清掉半成品，
  f1 不得留下成品；
* 客户端收到拒收即停止 f1，``reset_stream`` 拆除该流，并一次性收回 f1 占用
  的全部额度，第二份 f2 得以填满窗口；
* 等 f2 填满窗口后，客户端经控制流通知服务端“放行暂扣的确认”。服务端先把
  扣住的 f1#0 ACK 实际发出，再按序确认 f2 的正文块。f1#0 的 ACK 到达时其额度
  早已被收回，记账层识别为**迟到确认**，绝不释放 f2 的额度；
* f2 在原连接、原路 A 上传完，服务端落盘并回送成品回执，客户端校验落盘
  SHA-256。

应用协议（每条流首行为 JSON 头，``\\n`` 分隔；其后 f1/f2 为定长二进制正文，
服务端→客户端为逐行 JSON 控制帧）：

    客户端头(文件流): {"kind":"file","fid":"f1|f2","name":...,"size":...,"chunks":...,
                       "chunk_size":16384,"sha256":...}
    客户端头(控制流): {"kind":"control"}
    控制帧(服务端)  : {"type":"ack","fid":...,"seq":n}
                      {"type":"reject","fid":...,"seq":n,"reason":...}
                      {"type":"receipt","fid":...,"bytes":...,"sha256":...,"saved_to":...}
    控制命令(客户端): {"type":"release-acks"}
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import ssl
import time
import uuid
from dataclasses import dataclass
from functools import partial

from aioquic.asyncio import connect
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import (
    HandshakeCompleted,
    StreamDataReceived,
    StreamReset,
)
from aioquic.asyncio.protocol import QuicConnectionProtocol

from .flow_window import (
    CHUNKS,
    CHUNK_SIZE,
    FILE_SIZE,
    RESET_ERROR_CODE,
    InFlightWindow,
)
from .quic_parts import ALPN

logger = logging.getLogger("drill.reject")


class RejectBusyError(Exception):
    pass


@dataclass
class RejectParams:
    window_limit: int = 2       # 两条流共用的在途上限（2～8 块）
    pace_ms: int = 10           # 每块交给 QUIC 后的节奏间隔
    seed_f1: int = 101
    seed_f2: int = 202
    overall_timeout_s: float = 30.0


# --------------------------------------------------------------------------
# 演练会话状态（客户端与服务端协议在同一事件循环上共享）
# --------------------------------------------------------------------------


class RejectSession:
    def __init__(self, core, params: RejectParams) -> None:
        self.core = core
        self.params = params
        self.drill_id = uuid.uuid4().hex[:12]
        self.t0 = time.monotonic()
        self.timeline: list[dict] = []
        # 关键收发顺序（合并客户端/服务端视角的精简标签序列）
        self.key_order: list[str] = []

        self.window = InFlightWindow(limit=params.window_limit)

        self.sid: dict[str, int] = {}          # fid/control -> stream id
        self.file_name = {
            "f1": f"reject-{self.drill_id}-f1.bin",
            "f2": f"reject-{self.drill_id}-f2.bin",
        }
        self.saved_to: dict[str, str | None] = {"f1": None, "f2": None}
        self.partial_path = {
            "f1": os.path.join(core.data_dir, f".reject-{self.drill_id}-f1.part"),
            "f2": os.path.join(core.data_dir, f".reject-{self.drill_id}-f2.part"),
        }
        self.expected_sha: dict[str, str] = {}

        # 客户端侧同步事件
        self.reject_event = asyncio.Event()
        self.reject_frame: dict | None = None
        self.receipt_event = asyncio.Event()
        # f2 把共享窗口完全填满（在途额度全部属于 f2）时置位，服务端放行闸门等待它
        self.window_filled_event = asyncio.Event()
        self.receipt: dict | None = None
        self.f1_stop = False
        self.reclaimed_seqs: list[int] = []
        self.late_acks: list[dict] = []
        self.releases: list[dict] = []
        # (fid, seq) -> 收到该块 ACK 的事件（编排层用来等具体确认）
        self.ack_events: dict[tuple[str, int], asyncio.Event] = {}
        self.handover: list[dict] = []      # 交给 QUIC 的逐块记录
        self.client_odcid: str | None = None
        self.server_odcid: str | None = None
        self.error: str | None = None

    # -- 日志 ---------------------------------------------------------------

    def log(self, at: str, event: str, *, key: bool = False) -> None:
        t = (time.monotonic() - self.t0) * 1000
        self.timeline.append({"t_ms": round(t, 1), "at": at, "event": event})
        if key:
            self.key_order.append(f"{at}: {event}")
        logger.info("reject %s +%.1fms [%s] %s", self.drill_id, t, at, event)

    # -- 客户端协议收到服务端控制帧时调用 -----------------------------------

    def handle_client_frame(self, stream_id: int, frame: dict) -> None:
        ftype = frame.get("type")
        if ftype == "ack":
            fid, seq = frame["fid"], int(frame["seq"])
            owner = self.window.release(fid, seq)
            # 无论正常确认还是迟到确认，都唤醒等待该确认的编排逻辑
            ev = self.ack_events.get((fid, seq))
            if ev is not None:
                ev.set()
            if owner is None:
                # 额度已在拒收时收回：迟到确认不得释放第二份的额度
                self.late_acks.append({"fid": fid, "seq": seq})
                self.log(
                    "client",
                    f"late ACK {fid}#{seq} after reclaim -> ignored, "
                    f"window stays {self.window.used}/{self.window.limit}",
                    key=True,
                )
            else:
                self.releases.append({"fid": fid, "seq": seq})
                self.log(
                    "client",
                    f"ACK {fid}#{seq} released one credit "
                    f"(window {self.window.used}/{self.window.limit})",
                    key=True,
                )
        elif ftype == "reject":
            fid, seq = frame["fid"], int(frame["seq"])
            self.reject_frame = frame
            self.reclaimed_seqs = self.window.reclaim_all(fid)
            self.f1_stop = True
            self.log(
                "client",
                f"REJECT {fid}#{seq} via QUIC: stop {fid}, reclaim credits "
                f"{self.reclaimed_seqs} (window {self.window.used}/{self.window.limit})",
                key=True,
            )
            self.reject_event.set()
        elif ftype == "receipt":
            self.receipt = frame
            self.log(
                "client",
                f"receipt for {frame['fid']}: {frame['bytes']} bytes, "
                f"sha256 {frame['sha256'][:16]}…",
                key=True,
            )
            self.receipt_event.set()
        else:
            self.log("client", f"unknown frame on stream {stream_id}: {frame}")

    # -- 最终报告 -------------------------------------------------------------

    def result(self, relay_a, relay_b) -> dict:
        f2_disk_ok = False
        f2_disk_sha = None
        f2_path = self.saved_to["f2"]
        if f2_path and os.path.exists(f2_path):
            with open(f2_path, "rb") as f:
                f2_disk_sha = hashlib.sha256(f.read()).hexdigest()
            f2_disk_ok = f2_disk_sha == self.expected_sha["f2"]
        f1_artifact_left = os.path.exists(self.partial_path["f1"]) or os.path.exists(
            os.path.join(self.core.data_dir, self.file_name["f1"])
        )
        return {
            "drill_id": self.drill_id,
            "scenario": "rejection",
            "description": (
                "两份 256 KiB 样例经原路 A、在同一 QUIC 连接内各用一条流上传；"
                "共用在途窗口，第一份占满后被服务端拒收，客户端停传并收回额度，"
                "第二份填满窗口后在原连接传完并落盘校验"
            ),
            "params": {
                "file_size": FILE_SIZE,
                "chunk_size": CHUNK_SIZE,
                "chunks_per_file": CHUNKS,
                "window_limit_chunks": self.params.window_limit,
                "pace_ms": self.params.pace_ms,
            },
            "same_quic_connection": True,
            "connection": {
                "original_destination_connection_id_client": self.client_odcid,
                "original_destination_connection_id_server": self.server_odcid,
                "odcid_match": self.client_odcid == self.server_odcid,
                "stream_ids": dict(self.sid),
                "relay_path_used": "A",
            },
            "files": {
                "f1": {
                    "name": self.file_name["f1"],
                    "size": FILE_SIZE,
                    "sha256_expected": self.expected_sha.get("f1"),
                    "status": "rejected",
                    "reject_frame": self.reject_frame,
                    "chunks_handed_to_quic": len(
                        [h for h in self.handover if h["fid"] == "f1"]
                    ),
                    "credits_reclaimed_on_reject": self.reclaimed_seqs,
                    "reset_stream_error_code": RESET_ERROR_CODE,
                    "finished_artifact_left": f1_artifact_left,
                    "partial_removed": not os.path.exists(self.partial_path["f1"]),
                },
                "f2": {
                    "name": self.file_name["f2"],
                    "size": FILE_SIZE,
                    "sha256_expected": self.expected_sha.get("f2"),
                    "sha256_received": (self.receipt or {}).get("sha256"),
                    "sha256_match_receipt": (
                        (self.receipt or {}).get("sha256")
                        == self.expected_sha.get("f2")
                    ),
                    "sha256_on_disk": f2_disk_sha,
                    "sha256_match_on_disk": f2_disk_ok,
                    "status": "completed",
                    "saved_to": f2_path,
                    "chunks_handed_to_quic": len(
                        [h for h in self.handover if h["fid"] == "f2"]
                    ),
                },
            },
            "window": {
                **self.window.snapshot(),
                "releases": self.releases,
                "reclaimed_on_reject": self.reclaimed_seqs,
                "late_acks_ignored": self.late_acks,
                "final_used_chunks": self.window.used,
            },
            "relays": {
                "path_a_original": relay_a.stats(),
                "path_b_backup": relay_b.stats(),
            },
            "key_order": self.key_order,
            "timeline": self.timeline,
            "duration_ms": round((time.monotonic() - self.t0) * 1000, 1),
            "error": self.error,
        }


# --------------------------------------------------------------------------
# 服务端 QUIC 协议：f1 脚本化拒收、f2 正常落盘、暂扣/放行 ACK
# --------------------------------------------------------------------------


class RejectServerProtocol(QuicConnectionProtocol):
    def __init__(self, *args, core=None, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._core = core
        self._streams: dict[int, dict] = {}

    @property
    def session(self) -> RejectSession | None:
        return self._core.session if isinstance(self._core.session, RejectSession) else None

    def quic_event_received(self, event) -> None:
        session = self.session
        if isinstance(event, HandshakeCompleted):
            if session is not None:
                session.server_odcid = (
                    self._quic.original_destination_connection_id.hex()
                )
                session.log("server", "QUIC handshake completed (client arrived via path A)")
            return
        if session is None:
            return
        if isinstance(event, StreamReset):
            st = self._streams.get(event.stream_id)
            fid = st["header"]["fid"] if st and st.get("header") else event.stream_id
            session.log(
                "server",
                f"RESET_STREAM received on {fid} (error_code={event.error_code})",
                key=True,
            )
            if st and st.get("fd"):
                st["fd"].close()
                st["fd"] = None
            return
        if isinstance(event, StreamDataReceived):
            st = self._streams.setdefault(
                event.stream_id,
                {"buf": bytearray(), "header": None, "rx": 0, "ackq": [],
                 "held_ack": None, "fd": None, "rejected": False, "unblocked": False,
                 "release_task": None, "receipt_sent": False},
            )
            st["buf"] += event.data
            self._pump(event.stream_id, st, session)

    # -- 应用协议 -------------------------------------------------------------

    def _send_frame(self, stream_id: int, frame: dict) -> None:
        self._quic.send_stream_data(stream_id, (json.dumps(frame) + "\n").encode())

    def _pump(self, stream_id: int, st: dict, session: RejectSession) -> None:
        buf = st["buf"]
        if st["header"] is None:
            idx = buf.find(b"\n")
            if idx < 0:
                return
            st["header"] = json.loads(bytes(buf[: idx + 1]).decode("utf-8"))
            del buf[: idx + 1]
        header = st["header"]

        if header["kind"] == "control":
            while b"\n" in buf:
                line, _, rest = buf.partition(b"\n")
                buf[:] = rest
                cmd = json.loads(line.decode("utf-8"))
                if cmd.get("type") == "release-acks" and st["release_task"] is None:
                    # 在独立任务里执行，保证“扣住的确认先实际送达”再发 f2 的确认
                    st["release_task"] = asyncio.create_task(
                        self._release_held_acks(st, session)
                    )
            return

        fid = header["fid"]
        # 正文按定长 16 KiB 切块处理
        while len(buf) >= CHUNK_SIZE:
            chunk = bytes(buf[:CHUNK_SIZE])
            del buf[:CHUNK_SIZE]
            seq = st["rx"]
            st["rx"] += 1
            self._handle_body_chunk(stream_id, st, session, fid, seq, chunk)

    def _handle_body_chunk(
        self, stream_id: int, st: dict, session: RejectSession,
        fid: str, seq: int, chunk: bytes,
    ) -> None:
        if fid == "f1":
            if st["rejected"]:
                session.log("server", f"f1#{seq} arrived after reject, ignored (stream will be reset)")
                return
            if seq == 0:
                # 首块“写盘成功”，但 ACK 暂扣
                fd = open(session.partial_path["f1"], "wb")
                fd.write(chunk)
                fd.flush()
                os.fsync(fd.fileno())
                fd.close()
                st["held_ack"] = seq
                session.log(
                    "server",
                    "f1#0 written to disk, ACK withheld (held)",
                    key=True,
                )
            else:
                # 第二块模拟写盘失败：回报拒收并清掉半成品，f1 不留成品。
                # 首块的 ACK 仍然暂扣（held_ack 保持为 0），等编排放行后再补发。
                if os.path.exists(session.partial_path["f1"]):
                    os.unlink(session.partial_path["f1"])
                st["rejected"] = True
                self._send_frame(
                    stream_id,
                    {
                        "type": "reject",
                        "fid": "f1",
                        "seq": seq,
                        "reason": "simulated disk write failure on chunk #1",
                    },
                )
                self.transmit()
                session.log(
                    "server",
                    f"f1#{seq} disk write FAILED -> reject sent via QUIC, "
                    "partial file removed (no finished artifact)",
                    key=True,
                )
            return

        # f2：正常落盘，ACK 先排队，等放行命令
        if st["fd"] is None:
            st["fd"] = open(session.partial_path["f2"], "wb")
        st["fd"].write(chunk)
        st["ackq"].append(seq)
        session.log("server", f"f2#{seq} written to disk, ACK queued (held pending release)")
        if st["rx"] == CHUNKS:
            st["fd"].flush()
            os.fsync(st["fd"].fileno())
            st["fd"].close()
            st["fd"] = None
            final_path = os.path.join(self._core.data_dir, session.file_name["f2"])
            os.replace(session.partial_path["f2"], final_path)
            session.saved_to["f2"] = final_path
            with open(final_path, "rb") as f:
                digest = hashlib.sha256(f.read()).hexdigest()
            st["f2_digest"] = digest
            session.log("server", f"f2 all {CHUNKS} chunks landed: {final_path}")
        if st["unblocked"]:
            # 放行之后才到达的块：立即确认；若此时已收齐则补发成品回执
            self._drain_f2_acks(stream_id, st, session)
            if st["rx"] == CHUNKS:
                self._send_f2_receipt(stream_id, st, session)

    async def _release_held_acks(self, ctrl: dict, session: RejectSession) -> None:
        session.log(
            "server",
            "release-acks command received on control stream",
            key=True,
        )
        f1_sid = session.sid.get("f1")
        f2_sid = session.sid.get("f2")
        f1_st = self._streams.get(f1_sid) if f1_sid is not None else None
        f2_st = self._streams.get(f2_sid) if f2_sid is not None else None

        # 闸门：等第二份确实把共享窗口填满（在途额度全部属于 f2）。
        # 以客户端窗口记账为准，避免“f2 只拿到部分额度、服务端按块数空等”的死锁。
        await session.window_filled_event.wait()
        f2_disk = f2_st["rx"] if f2_st is not None else 0
        session.log(
            "server",
            f"f2 filled the shared window ({f2_disk} f2 chunks already on disk); "
            "releasing held ACKs",
            key=True,
        )

        # 1) 先把扣住的 f1#0 ACK 实际送达客户端（单独一个 UDP 数据报）
        if f1_st is not None and f1_st.get("held_ack") is not None:
            seq = f1_st["held_ack"]
            f1_st["held_ack"] = None
            self._send_frame(f1_sid, {"type": "ack", "fid": "f1", "seq": seq})
            self.transmit()
            session.log(
                "server",
                f"held ACK f1#{seq} now actually transmitted to client "
                "(before any f2 ACK)",
                key=True,
            )
            # 留出一个调度间隔，确保该数据报已实际进入 socket，再发 f2 的确认
            await asyncio.sleep(0.03)

        # 2) 再按序确认第二份 f2 的正文块
        if f2_st is not None:
            f2_st["unblocked"] = True
            self._drain_f2_acks(f2_sid, f2_st, session)
            # 3) f2 已收齐则回送成品回执并 FIN
            if f2_st["rx"] == CHUNKS:
                self._send_f2_receipt(f2_sid, f2_st, session)

    def _send_f2_receipt(self, stream_id: int, st: dict, session: RejectSession) -> None:
        if st.get("receipt_sent"):
            return
        st["receipt_sent"] = True
        self._send_frame(
            stream_id,
            {
                "type": "receipt",
                "fid": "f2",
                "bytes": FILE_SIZE,
                "sha256": st["f2_digest"],
                "saved_to": session.saved_to["f2"],
            },
        )
        self._quic.send_stream_data(stream_id, b"", end_stream=True)
        self.transmit()
        session.log(
            "server",
            "f2 receipt sent on its upload stream (FIN)",
            key=True,
        )

    def _drain_f2_acks(self, stream_id: int, st: dict, session: RejectSession) -> None:
        while st["ackq"]:
            seq = st["ackq"].pop(0)
            self._send_frame(stream_id, {"type": "ack", "fid": "f2", "seq": seq})
            session.log("server", f"ACK f2#{seq} transmitted to client", key=(seq < 3))
        self.transmit()


# --------------------------------------------------------------------------
# 客户端 QUIC 协议：解析服务端控制帧
# --------------------------------------------------------------------------


class RejectClientProtocol(QuicConnectionProtocol):
    def __init__(self, *args, core=None, session: RejectSession | None = None, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._core = core
        self._session = session
        self._bufs: dict[int, bytearray] = {}

    def quic_event_received(self, event) -> None:
        session = self._session
        if isinstance(event, HandshakeCompleted):
            if session is not None:
                session.log("client", "QUIC handshake completed through relay A")
            return
        if session is None:
            return
        if isinstance(event, StreamReset):
            session.log(
                "client",
                f"peer RESET_STREAM on stream {event.stream_id} "
                f"(error_code={event.error_code})",
            )
            return
        if isinstance(event, StreamDataReceived):
            buf = self._bufs.setdefault(event.stream_id, bytearray())
            buf += event.data
            while b"\n" in buf:
                line, _, rest = buf.partition(b"\n")
                buf[:] = rest
                frame = json.loads(line.decode("utf-8"))
                session.handle_client_frame(event.stream_id, frame)


# --------------------------------------------------------------------------
# 演练编排
# --------------------------------------------------------------------------


async def run_reject_drill(core, params: RejectParams) -> dict:
    if not (2 <= params.window_limit <= 8):
        raise ValueError("window_limit must be within 2..8 chunks")
    if core.lock.locked():
        raise RejectBusyError()
    async with core.lock:
        session = RejectSession(core, params)
        core.session = session
        try:
            await asyncio.wait_for(
                _run_inner(core, session, params),
                timeout=params.overall_timeout_s,
            )
        except asyncio.TimeoutError:
            session.error = f"rejection drill timed out after {params.overall_timeout_s}s"
            session.log("client", session.error)
        except Exception as exc:  # noqa: BLE001 - 任何异常都作为演练错误回报
            session.error = f"{type(exc).__name__}: {exc}"
            session.log("client", f"drill error: {session.error}")
            logger.exception("reject drill %s failed", session.drill_id)
        result = session.result(core.relay_a, core.relay_b)
        core.session = None
        core.server_protocol = None
        return result


def _sample(seed: int) -> bytes:
    return random.Random(seed).randbytes(FILE_SIZE)


async def _run_inner(core, session: RejectSession, params: RejectParams) -> None:
    assert core.relay_a is not None and core.relay_b is not None
    core.relay_a.reset()
    core.relay_b.reset()
    os.makedirs(core.data_dir, exist_ok=True)
    session.log("client", f"relays reset; both files will use path A only (window={params.window_limit} chunks)")

    samples = {
        "f1": _sample(params.seed_f1),
        "f2": _sample(params.seed_f2),
    }
    for fid, data in samples.items():
        session.expected_sha[fid] = hashlib.sha256(data).hexdigest()
        session.log(
            "client",
            f"sample {fid} generated: {session.file_name[fid]} ({FILE_SIZE} bytes, "
            f"{CHUNKS} x {CHUNK_SIZE} bytes, sha256 {session.expected_sha[fid][:16]}…)",
        )

    client_config = QuicConfiguration(
        is_client=True,
        alpn_protocols=ALPN,
        max_data=1 << 26,
        max_stream_data=1 << 26,
        idle_timeout=30,
    )
    client_config.verify_mode = ssl.CERT_NONE

    async with connect(
        core.relay_a_addr[0],
        core.relay_a_addr[1],
        configuration=client_config,
        create_protocol=partial(RejectClientProtocol, core=core, session=session),
    ) as client:
        session.client_odcid = client._quic.original_destination_connection_id.hex()

        # 同一连接内开三条客户端双向流：f1、f2 各一条，控制流一条
        sid_f1 = client._quic.get_next_available_stream_id()
        sid_f2 = client._quic.get_next_available_stream_id()
        sid_ctrl = client._quic.get_next_available_stream_id()
        session.sid = {"f1": sid_f1, "f2": sid_f2, "control": sid_ctrl}
        session.log(
            "client",
            f"streams opened in one connection: f1={sid_f1}, f2={sid_f2}, control={sid_ctrl}",
            key=True,
        )

        for fid, sid in (("f1", sid_f1), ("f2", sid_f2)):
            header = {
                "kind": "file",
                "fid": fid,
                "name": session.file_name[fid],
                "size": FILE_SIZE,
                "chunks": CHUNKS,
                "chunk_size": CHUNK_SIZE,
                "sha256": session.expected_sha[fid],
            }
            client._quic.send_stream_data(sid, (json.dumps(header) + "\n").encode())
        client._quic.send_stream_data(
            sid_ctrl, (json.dumps({"kind": "control"}) + "\n").encode()
        )
        client.transmit()

        async def send_file(fid: str, sid: int, data: bytes) -> None:
            # 保证“第一份先占满额度”：f2 在 f1 把窗口占满之前不得开始占额度。
            # f1 很快就会在第 window_limit 块上占满，随后被拒收并释放等待者。
            if fid == "f2":
                while (
                    not session.f1_stop
                    and session.window.used < session.window.limit
                ):
                    await asyncio.sleep(0.002)
            for seq in range(CHUNKS):
                if fid == "f1" and session.f1_stop:
                    session.log("client", f"sender {fid} stopped before chunk #{seq}")
                    return
                await session.window.acquire(fid, seq)
                chunk = data[seq * CHUNK_SIZE : (seq + 1) * CHUNK_SIZE]
                client._quic.send_stream_data(
                    sid, chunk, end_stream=(fid == "f2" and seq == CHUNKS - 1)
                )
                client.transmit()
                session.handover.append({"fid": fid, "seq": seq})
                session.log(
                    "client",
                    f"handed {fid}#{seq} to QUIC, credit occupied "
                    f"(window {session.window.used}/{session.window.limit}, "
                    f"peak {session.window.peak})",
                    key=(fid == "f1" and seq < 2) or (fid == "f2" and seq < 2),
                )
                if params.pace_ms:
                    await asyncio.sleep(params.pace_ms / 1000)
            session.log("client", f"{fid}: all {CHUNKS} chunks handed to QUIC (FIN sent)")

        tasks = [
            asyncio.create_task(send_file("f1", sid_f1, samples["f1"])),
            asyncio.create_task(send_file("f2", sid_f2, samples["f2"])),
        ]
        try:
            # 第一份先占满窗口，随后收到拒收；f1 发送任务自行结束
            await asyncio.wait_for(session.reject_event.wait(), timeout=15)
            await asyncio.wait_for(tasks[0], timeout=5)

            # 提前下发“放行”命令；服务端会等到 f2 把窗口填满后才真正放行，
            # 这样 f2 的发送任务不会因为无额度而永久阻塞
            client._quic.send_stream_data(
                sid_ctrl,
                (json.dumps({"type": "release-acks"}) + "\n").encode(),
                end_stream=True,
            )
            client.transmit()
            session.log(
                "client",
                "release-acks sent (server will gate until f2 fills the window)",
            )

            # 等第二份填满窗口：f1 已无在途块，且当前在途额度全部由 f2 占用。
            # （受拒收竞态影响，f2 可能已先占部分额度；只要在途的都是 f2，
            #  后续额度就只会被 f2 取得，即视为 f2 已接管/填满窗口。）
            filled = await _wait_until(
                lambda: session.window.used > 0
                and bool(session.window.outstanding.get("f2"))
                and not session.window.outstanding.get("f1"),
                timeout=10,
            )
            if not filled:
                raise RuntimeError("f2 never filled the shared in-flight window")
            session.window_filled_event.set()
            session.log(
                "client",
                f"f2 filled the shared window "
                f"({session.window.used}/{session.window.limit}, peak {session.window.peak})",
                key=True,
            )

            # 服务端此时才补发扣住的 f1#0 ACK：其额度已在拒收时收回，
            # 必须被识别为迟到确认，且不得改变 f2 的在途窗口
            used_before_late = session.window.used
            late_ev = session.ack_events.setdefault(("f1", 0), asyncio.Event())
            await asyncio.wait_for(late_ev.wait(), timeout=10)
            if not any(a["fid"] == "f1" and a["seq"] == 0 for a in session.late_acks):
                raise RuntimeError("held f1#0 ACK was not classified as a late ACK")
            if session.window.used != used_before_late:
                raise RuntimeError(
                    f"late ACK altered f2 window: {used_before_late} -> "
                    f"{session.window.used}"
                )
            session.log(
                "client",
                "late f1#0 ACK actually received and ignored; "
                f"window unchanged at {session.window.used}/{session.window.limit} "
                "(no f2 credit released)",
                key=True,
            )

            # 迟到确认已经实际送达，现在再 RESET 拆除 f1 流
            client._quic.reset_stream(sid_f1, RESET_ERROR_CODE)
            client.transmit()
            session.log(
                "client",
                f"RESET_STREAM f1 (sid={sid_f1}, error_code={RESET_ERROR_CODE}); "
                f"reclaimed credits {session.reclaimed_seqs}",
                key=True,
            )

            await asyncio.wait_for(session.receipt_event.wait(), timeout=15)
            await tasks[1]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        # 客户端视角核对落盘成品
        receipt = session.receipt or {}
        f2_path = receipt.get("saved_to")
        if not f2_path or not os.path.exists(f2_path):
            raise RuntimeError("f2 finished artifact missing on disk")
        with open(f2_path, "rb") as f:
            disk_sha = hashlib.sha256(f.read()).hexdigest()
        if disk_sha != session.expected_sha["f2"]:
            raise RuntimeError(f"f2 sha256 mismatch: disk={disk_sha}")
        if os.path.exists(session.partial_path["f1"]) or os.path.exists(
            os.path.join(core.data_dir, session.file_name["f1"])
        ):
            raise RuntimeError("rejected f1 left an artifact on disk")
        stats_b = core.relay_b.stats()
        if stats_b["up_forwarded"] or stats_b["down_forwarded"]:
            raise RuntimeError(f"path B unexpectedly carried traffic: {stats_b}")
        stats_a = core.relay_a.stats()
        session.log(
            "client",
            f"verified f2 on disk: sha256 {disk_sha[:16]}… matches expected; "
            f"no f1 artifact remains; path A forwarded {stats_a['up_forwarded']} up / "
            f"{stats_a['down_forwarded']} down packets, path B carried none",
            key=True,
        )


async def _wait_until(pred, timeout: float) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if pred():
            return True
        await asyncio.sleep(0.005)
    return pred()
