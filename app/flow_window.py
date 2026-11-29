"""Shared in-flight credit window for the rejection drill.

The two upload streams of the rejection drill share *one* application-level
in-flight limit.  A body chunk "占用额度" the moment it is handed to QUIC
(``acquire``), and the credit is "释放" only when the client receives the
server's corresponding write-to-disk acknowledgement for that exact chunk
(``release``).

The bookkeeping is deliberately pure-Python (standard library only) so it can
be unit-tested offline without aioquic.  ``acquire`` is an asyncio coroutine
(the sender waits for a free credit), while ``release`` / ``reclaim_all`` are
synchronous because they are invoked from protocol callbacks; a plain
``threading.Lock`` guards the counters and an ``asyncio.Event`` wakes waiting
senders.
"""

from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass, field

# 拒收演练的固定块参数（放在无第三方依赖的模块里，便于离线自测复用）
FILE_SIZE = 256 * 1024            # 每份样例 256 KiB
CHUNK_SIZE = 16 * 1024            # 每块 16 KiB
CHUNKS = FILE_SIZE // CHUNK_SIZE  # 每份 16 块
RESET_ERROR_CODE = 1


@dataclass
class InFlightWindow:
    """Shared chunk-credit window used by both upload streams."""

    limit: int
    used: int = 0
    peak: int = 0
    # per-stream outstanding chunk sequence numbers, for diagnostics and for
    # reclaiming every credit of a rejected stream in one step
    outstanding: dict[str, set[int]] = field(default_factory=dict)
    # outstanding (stream, seq) -> owning stream.  Sequence numbers restart at
    # 0 on every stream, so the owner must be keyed by (stream, seq): a late
    # ACK for f1#0 must never match f2#0 and free f2's credit.
    owner: dict[tuple[str, int], str] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _wake: asyncio.Event = field(default_factory=asyncio.Event)

    async def acquire(self, stream: str, seq: int) -> None:
        """Wait until a credit is free, then mark chunk ``seq`` as in flight."""
        while True:
            with self._lock:
                if self.used < self.limit:
                    self.used += 1
                    if self.used > self.peak:
                        self.peak = self.used
                    self.outstanding.setdefault(stream, set()).add(seq)
                    self.owner[(stream, seq)] = stream
                    return
                self._wake.clear()
            await self._wake.wait()

    def release(self, stream: str, seq: int) -> str | None:
        """Release the credit of an acknowledged chunk.

        Returns the owning stream, or ``None`` when the credit is no longer
        outstanding (e.g. an ACK that arrives after the stream was rejected
        and its credits reclaimed — a "迟到确认").  Such a late ACK must never
        free another stream's credit, which is enforced here by matching both
        the stream id and the chunk sequence.
        """
        with self._lock:
            owner_stream = self.owner.pop((stream, seq), None)
            if owner_stream is None:
                return None
            self.outstanding[owner_stream].discard(seq)
            self.used -= 1
            self._wake.set()
            return owner_stream

    def reclaim_all(self, stream: str) -> list[int]:
        """Take back every credit held by a rejected stream.

        Called when the client receives a rejection: it stops the stream and
        reclaims its in-flight credits so the surviving stream can fill the
        window.  Returns the reclaimed sequence numbers.
        """
        with self._lock:
            seqs = sorted(self.outstanding.pop(stream, set()))
            for seq in seqs:
                self.owner.pop((stream, seq), None)
            self.used -= len(seqs)
            if self.used < 0:  # defensive; bookkeeping invariants forbid this
                raise AssertionError("in-flight window used-count went negative")
            self._wake.set()
            return seqs

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "limit_chunks": self.limit,
                "used_chunks": self.used,
                "peak_chunks": self.peak,
                "outstanding_by_stream": {
                    stream_name: sorted(seqs)
                    for stream_name, seqs in self.outstanding.items()
                },
            }
