"""FastAPI front-end for the QUIC path-switch drill.

Open /docs and launch a drill with POST /api/drill.  The whole exercise runs
inside this service: a QUIC server (aioquic), two local UDP relay paths
(original A / backup B) and a QUIC client that uploads a sample file.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from .core import DrillBusyError, DrillCore, DrillParams
from .reject_drill import RejectBusyError, RejectParams

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
logger = logging.getLogger("drill.main")

core = DrillCore.from_env()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await core.start()
    logger.info("drill core up; swagger UI at /docs")
    yield
    await core.stop()


app = FastAPI(
    title="采集器上传换路 / 拒收演练 API",
    description=(
        "两个可反复执行的 QUIC 演练：\n\n"
        "1. **换路演练** `POST /api/drill`：两路本地 UDP 转发（原路 A / 备用路 B），"
        "收到半份文件时探测备用路（可模拟任一方向断流），探测期间原路照传；"
        "备用路送达后续正文并带回回执后、在文件收完前关闭原路；备用路不通则报告失败、"
        "原路传到结束。两种结果都沿用同一 QUIC 连接和同一上传流。\n\n"
        "2. **拒收演练** `POST /api/reject-drill`：两份 256 KiB 样例经原路 A 实传、"
        "在同一 QUIC 连接内各用一条流，共用 2～8 块的在途额度窗口；第一份占满窗口后"
        "被服务端拒收（首块暂扣确认、次块模拟写盘失败），客户端停传并收回额度，"
        "第二份填满窗口后在原连接传完并校验落盘 SHA-256；迟到确认不得释放第二份的额度。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


class DrillRequest(BaseModel):
    size: int = Field(
        2_000_000, ge=65_536, le=32_000_000, description="样例文件大小（字节）"
    )
    chunk_size: int = Field(16_000, ge=1_000, le=64_000, description="每次写入的字节数")
    pace_ms: int = Field(20, ge=0, le=1_000, description="每块发送间隔毫秒数（演练节奏）")
    backup_cut: Literal["none", "up", "down"] = Field(
        "none",
        description="备用路断流方向：up=客户端→服务端，down=服务端→客户端，none=不断流",
    )
    probe_timeout_ms: int = Field(
        600, ge=100, le=10_000, description="备用路探测超时（毫秒）"
    )
    settle_ms: int = Field(
        100, ge=0, le=2_000, description="换路后、关原路前的稳定等待（毫秒）"
    )
    seed: int | None = Field(None, description="样例文件内容随机种子（可复现）")
    overall_timeout_s: float = Field(30.0, ge=5.0, le=120.0, description="演练总超时（秒）")


class RejectDrillRequest(BaseModel):
    window_limit: int = Field(
        2, ge=2, le=8, description="两条流共用的在途上限（块，每块 16 KiB，2～8）"
    )
    pace_ms: int = Field(10, ge=0, le=1_000, description="每块交给 QUIC 后的节奏间隔（毫秒）")
    seed_f1: int = Field(101, description="第一份（被拒收）样例内容随机种子")
    seed_f2: int = Field(202, description="第二份（传完）样例内容随机种子")
    overall_timeout_s: float = Field(30.0, ge=5.0, le=120.0, description="演练总超时（秒）")


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/docs")


@app.get("/api/health")
async def health():
    return {
        "status": "ok",
        "docs": "/docs",
        "drill_endpoint": "POST /api/drill",
        "reject_drill_endpoint": "POST /api/reject-drill",
    }


@app.get("/api/paths")
async def paths():
    """两路 UDP 转发的实时状态与计数。"""
    return {
        "quic_server": core.quic_addr,
        "path_a_original": {"relay": core.relay_a_addr, **core.relay_a.stats()},
        "path_b_backup": {"relay": core.relay_b_addr, **core.relay_b.stats()},
        "drill_running": core.lock.locked(),
    }


@app.post("/api/drill")
async def run_drill(req: DrillRequest):
    """跑一次换路演练，返回换路结果、各路实收包数、关原路时已收字节数和成品 SHA-256。"""
    try:
        return await core.run_drill(DrillParams(**req.model_dump()))
    except DrillBusyError:
        raise HTTPException(status_code=409, detail="another drill is already running")


@app.post("/api/reject-drill")
async def run_reject_drill(req: RejectDrillRequest):
    """跑一次拒收演练：两份 256 KiB 样例同连接各一流、共用在途窗口。

    返回各流结果、在途峰值、关键收发顺序与成品 SHA-256（含落盘复核）。
    """
    try:
        return await core.run_reject_drill(RejectParams(**req.model_dump()))
    except RejectBusyError:
        raise HTTPException(status_code=409, detail="another drill is already running")
