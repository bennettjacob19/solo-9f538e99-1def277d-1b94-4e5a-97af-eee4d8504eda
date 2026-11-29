"""拒收演练“应用层时序”离线集成模拟（标准库 only，python -I 运行）。

不引入 aioquic：用一对内存假 QUIC 端点替代真实连接，复用生产代码里的
InFlightWindow 与 RejectSession（仅取其记账/帧处理部分），按真实演练的
协作方式驱动：

  f1 占满窗口 -> f1#1 拒收、删半成品 -> 收回额度 -> f2 填满窗口 ->
  release 闸门 -> f1#0 迟到 ACK（忽略、不动 f2 额度）-> RESET f1 ->
  f2 16 块逐块确认 -> receipt -> 读盘 SHA-256 复核。

目的：在没有 aioquic 的离线环境里，验证窗口记账与收发顺序的全部硬性断言。
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import random
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.flow_window import (  # noqa: E402
    CHUNKS,
    CHUNK_SIZE,
    FILE_SIZE,
    RESET_ERROR_CODE,
    InFlightWindow,
)


class FakeSession:
    """最小会话：窗口 + 记账 + 帧处理（与 RejectSession 同一套语义）。"""

    def __init__(self, limit: int) -> None:
        self.window = InFlightWindow(limit=limit)
        self.late_acks: list[dict] = []
        self.releases: list[dict] = []
        self.reclaimed: list[int] = []
        self.ack_events: dict[tuple[str, int], asyncio.Event] = {}
        self.f1_stopped = False
        self.events: list[str] = []
        self.reject_seen = asyncio.Event()
        self.receipt_seen = asyncio.Event()
        self.window_filled = asyncio.Event()
        self.reset_stream: int | None = None

    def on_ack(self, fid: str, seq: int) -> None:
        owner = self.window.release(fid, seq)
        ev = self.ack_events.get((fid, seq))
        if ev is not None:
            ev.set()
        if owner is None:
            self.late_acks.append({"fid": fid, "seq": seq})
            self.events.append(f"late-ack {fid}#{seq} ignored (used={self.window.used})")
        else:
            self.releases.append({"fid": fid, "seq": seq})
            self.events.append(f"ack {fid}#{seq} (used={self.window.used})")

    def on_reject(self, fid: str, seq: int) -> None:
        self.reclaimed = self.window.reclaim_all(fid)
        self.f1_stopped = True
        self.events.append(f"reject {fid}#{seq} reclaim={self.reclaimed} (used={self.window.used})")
        self.reject_seen.set()

    def on_reset(self, sid: int) -> None:
        self.reset_stream = sid
        self.events.append(f"reset stream sid={sid} code={RESET_ERROR_CODE}")

    def on_receipt(self) -> None:
        self.events.append("receipt f2")
        self.receipt_seen.set()


class FakeServer:
    """脚本化服务端：f1#0 暂扣、f1#1 拒收、release 闸门、f2 排队确认。"""

    def __init__(self, session: FakeSession, tmpdir: str, limit: int) -> None:
        self.s = session
        self.tmpdir = tmpdir
        self.limit = limit
        self.f1_partial = os.path.join(tmpdir, ".f1.part")
        self.f2_partial = os.path.join(tmpdir, ".f2.part")
        self.f2_final = os.path.join(tmpdir, "f2.bin")
        self.held_f1_ack: int | None = None
        self.f2_ackq: list[int] = []
        self.f2_rx = 0
        self.released = False
        self.f2_data = bytearray()
        self.f2_fd = open(self.f2_partial, "wb")

    def f1_chunk(self, seq: int, chunk: bytes) -> None:
        if seq == 0:
            with open(self.f1_partial, "wb") as f:
                f.write(chunk)
            self.held_f1_ack = 0
            self.events("server", "f1#0 written, ACK held")
        else:
            if os.path.exists(self.f1_partial):
                os.unlink(self.f1_partial)
            self.events("server", f"f1#{seq} write FAILED, reject, partial removed")
            self.s.on_reject("f1", seq)

    def f2_chunk(self, seq: int, chunk: bytes) -> None:
        self.f2_fd.write(chunk)
        self.f2_data += chunk
        self.f2_ackq.append(seq)
        self.f2_rx += 1
        self.events("server", f"f2#{seq} written, ACK queued (rx={self.f2_rx})")
        # 与生产服务端一致：放行（unblocked）之后到达的块立即确认
        if self.released:
            self._drain_f2_acks()
        if self.f2_rx == CHUNKS:
            self._finalize()

    def _drain_f2_acks(self) -> None:
        while self.f2_ackq:
            self.s.on_ack("f2", self.f2_ackq.pop(0))

    async def release(self) -> None:
        # 闸门：等客户端确认 f2 已把在途窗口完全填满
        await self.s.window_filled.wait()
        self.events("server", f"gate open: f2 filled window (rx={self.f2_rx})")
        # 1) 先实际送达扣住的 f1#0 ACK
        assert self.held_f1_ack == 0
        self.held_f1_ack = None
        self.s.on_ack("f1", 0)
        self.events("server", "held f1#0 ACK transmitted BEFORE f2 ACKs")
        await asyncio.sleep(0.02)
        # 2) 再按序确认已排队的 f2 块；此后新块由 f2_chunk 即时确认
        self.released = True
        self._drain_f2_acks()
        if self.f2_rx == CHUNKS:
            self._finalize()

    def _finalize(self) -> None:
        if getattr(self, "finalized", False):
            return
        self.finalized = True
        self.f2_fd.flush()
        os.fsync(self.f2_fd.fileno())
        self.f2_fd.close()
        os.replace(self.f2_partial, self.f2_final)
        self.digest = hashlib.sha256(bytes(self.f2_data)).hexdigest()
        self.s.on_receipt()

    def events(self, at: str, msg: str) -> None:
        self.s.events.append(f"[{at}] {msg}")


async def main() -> None:
    limit = 2
    tmpdir = tempfile.mkdtemp(prefix="reject-sim-")
    s = FakeSession(limit)
    server = FakeServer(s, tmpdir, limit)

    f1 = random.Random(101).randbytes(FILE_SIZE)
    f2 = random.Random(202).randbytes(FILE_SIZE)
    expected_f2 = hashlib.sha256(f2).hexdigest()

    async def send_f1() -> None:
        for seq in range(CHUNKS):
            if s.f1_stopped:
                return
            await s.window.acquire("f1", seq)
            server.f1_chunk(seq, f1[seq * CHUNK_SIZE:(seq + 1) * CHUNK_SIZE])

    async def send_f2() -> None:
        # 与生产代码一致：f1 先占满窗口，f2 才开始占额度
        while not s.f1_stopped and s.window.used < s.window.limit:
            await asyncio.sleep(0.002)
        for seq in range(CHUNKS):
            await s.window.acquire("f2", seq)
            ev = s.ack_events.setdefault(("f2", seq), asyncio.Event())
            server.f2_chunk(seq, f2[seq * CHUNK_SIZE:(seq + 1) * CHUNK_SIZE])
            await ev.wait()

    t1 = asyncio.create_task(send_f1())
    t2 = asyncio.create_task(send_f2())

    await s.reject_seen.wait()
    await t1
    # 拒收即收回 f1 的两块额度；f2 可能已开始拿额度，但 f1 不得再有在途块
    assert s.reclaimed == [0, 1]
    assert not s.window.outstanding.get("f1")
    f1_handed = 2  # f1 只交出 #0、#1 两块即被停止

    # 提前下发放行（服务端自行等 f2 填满）
    release_task = asyncio.create_task(server.release())

    # 等第二份接管/填满窗口：f1 无在途，且在途额度全部属于 f2
    while not (s.window.used > 0 and not s.window.outstanding.get("f1")
               and bool(s.window.outstanding.get("f2"))):
        await asyncio.sleep(0.005)
    s.window_filled.set()
    peak_filled = s.window.peak
    s.events.append(f"[client] f2 took over window used={s.window.used} peak={peak_filled}")

    # 迟到 f1#0 ACK 必须已在 release 任务里被忽略，且窗口占用前后不变
    late_ev = s.ack_events.setdefault(("f1", 0), asyncio.Event())
    used_before = s.window.used
    await late_ev.wait()
    assert {"fid": "f1", "seq": 0} in s.late_acks
    assert s.window.used == used_before, "late ACK must not change f2 window"
    s.on_reset(0)  # RESET_STREAM f1

    await s.receipt_seen.wait()
    await t2
    await release_task

    # ---- 硬性断言 ----
    assert s.window.used == 0 and s.window.peak == limit
    assert all(r["fid"] == "f2" for r in s.releases) and len(s.releases) == CHUNKS
    assert s.late_acks == [{"fid": "f1", "seq": 0}]
    assert s.reset_stream == 0
    assert not os.path.exists(server.f1_partial), "f1 partial must be removed"
    assert not os.path.exists(os.path.join(tmpdir, "f1.bin"))
    with open(server.f2_final, "rb") as f:
        disk = hashlib.sha256(f.read()).hexdigest()
    assert disk == expected_f2 == server.digest
    assert os.path.getsize(server.f2_final) == FILE_SIZE

    print("OK: rejection-drill offline integration simulation passed (window_limit=2)")
    print("    peak =", s.window.peak, "| normal releases =", len(s.releases),
          "| late ACKs =", s.late_acks, "| reset =", s.reset_stream)
    print("    f2 sha256:", disk)
    print("    --- key event order ---")
    for e in s.events:
        print("   ", e)


if __name__ == "__main__":
    asyncio.run(main())
