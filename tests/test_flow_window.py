"""InFlightWindow 离线自测（标准库 only，python -I 可直接运行）。

按拒收演练“两块额度”的真实时序验证窗口记账，重点保证：

* 正文块交给 QUIC 即占用额度，收到对应 ACK 才释放；
* 第一份先占满窗口，第二份的 acquire 必须等待；
* 拒收后一次性收回第一份的全部额度，第二份随即填满窗口；
* 迟到的 f1 确认（额度已收回）不释放任何额度，尤其不得误放 f2#0；
* 在途峰值等于上限，窗口最终归零。
"""

from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.flow_window import InFlightWindow  # noqa: E402


async def main() -> None:
    win = InFlightWindow(limit=2)

    # 1) f1 先占满两块额度
    await win.acquire("f1", 0)
    await win.acquire("f1", 1)
    assert win.used == 2 and win.peak == 2, win.snapshot()

    # 2) f2 想再占 -> 必须等待（给它一个后台任务）
    f2_got = asyncio.Event()

    async def f2_acquire() -> None:
        await win.acquire("f2", 0)
        f2_got.set()

    task = asyncio.create_task(f2_acquire())
    await asyncio.sleep(0.02)
    assert not f2_got.is_set(), "f2 must block while f1 fills the window"
    assert win.used == 2

    # 3) 收到拒收：停 f1，收回它占用的全部额度
    reclaimed = win.reclaim_all("f1")
    assert reclaimed == [0, 1], reclaimed
    assert win.used == 0 and win.outstanding.get("f1") is None

    # 4) f2 拿到额度并填满窗口
    await asyncio.wait_for(task, timeout=1)
    assert f2_got.is_set()
    await win.acquire("f2", 1)
    assert win.used == 2 and win.peak == 2, win.snapshot()
    assert win.outstanding == {"f2": {0, 1}}, win.snapshot()

    # 5) 迟到的 f1#0 / f1#1 确认：额度已收回，必须全部忽略，
    #    绝不能因为序号同为 0 而释放 f2#0 的额度
    assert win.release("f1", 0) is None
    assert win.release("f1", 1) is None
    assert win.used == 2, f"late ACK freed foreign credit: {win.snapshot()}"
    assert win.outstanding == {"f2": {0, 1}}

    # 6) f2 自己的 ACK 按序释放
    assert win.release("f2", 0) == "f2"
    assert win.used == 1
    assert win.release("f2", 1) == "f2"
    assert win.used == 0 and not win.owner

    # 7) 更大窗口（8 块）下峰值记账与重复释放保护
    win8 = InFlightWindow(limit=8)
    for seq in range(8):
        await win8.acquire("f1", seq)
    assert win8.used == 8 and win8.peak == 8
    assert win8.release("f1", 0) == "f1"
    assert win8.release("f1", 0) is None, "double release must be ignored"
    assert win8.used == 7
    assert win8.reclaim_all("f1") == [1, 2, 3, 4, 5, 6, 7]
    assert win8.used == 0

    print("OK: InFlightWindow self-test passed (limit=2 scenario + limit=8 checks)")
    print("    final snapshots:", win.snapshot(), win8.snapshot())


if __name__ == "__main__":
    asyncio.run(main())
