"""三段耗时指标：受理入队 / 队列取数 / 账本入账。

每个 StageStats 同时保留：
  - 自进程启动以来的累计 count / total_ms（用于看总量与平均）；
  - 最近 SAMPLE_WINDOW 个样本的环形缓冲（用于 p50/p95/最近值，反映当前积压下的真实开销）。

所有方法线程安全（HTTP 受理线程、worker 调度线程、加速入账线程池都会记录）。
"""
from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any

STAGE_ACCEPT = "accept_enqueue"   # 受理入队：API 校验 + 分配流水 + 落库 + RPUSH + 标记 enqueued
STAGE_FETCH = "queue_fetch"       # 队列取数：Redis 扫描/认领（含解码）
STAGE_LEDGER = "ledger_post"      # 账本入账：一个 DB 事务内的记账规则执行

STAGE_LABELS = {
    STAGE_ACCEPT: "受理入队",
    STAGE_FETCH: "队列取数",
    STAGE_LEDGER: "账本入账",
}

SAMPLE_WINDOW = 512


class StageStats:
    def __init__(self, name: str, window: int = SAMPLE_WINDOW):
        self.name = name
        self._lock = threading.Lock()
        self._samples: deque[float] = deque(maxlen=window)
        self.count = 0
        self.total_ms = 0.0
        self.last_ms: float | None = None
        self.max_ms = 0.0

    def record(self, ms: float) -> None:
        if ms < 0:
            return
        with self._lock:
            self.count += 1
            self.total_ms += ms
            self.last_ms = ms
            if ms > self.max_ms:
                self.max_ms = ms
            self._samples.append(ms)

    @staticmethod
    def _percentile(sorted_vals: list[float], q: float) -> float | None:
        if not sorted_vals:
            return None
        idx = min(len(sorted_vals) - 1, int(round((len(sorted_vals) - 1) * q)))
        return round(sorted_vals[idx], 3)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            samples = sorted(self._samples)
            count = self.count
            total = self.total_ms
            last = self.last_ms
            mx = self.max_ms
            window_n = len(samples)
            return {
                "stage": self.name,
                "label": STAGE_LABELS.get(self.name, self.name),
                "count": count,
                "window_samples": window_n,
                "total_ms": round(total, 2),
                "avg_ms": round(total / count, 3) if count else None,
                "last_ms": round(last, 3) if last is not None else None,
                "max_ms": round(mx, 3),
                "p50_ms": self._percentile(samples, 0.50),
                "p95_ms": self._percentile(samples, 0.95),
                "p99_ms": self._percentile(samples, 0.99),
                "window_avg_ms": round(sum(samples) / window_n, 3) if window_n else None,
            }

    def reset_window(self) -> None:
        """切换模式等场景下清空近期样本（累计计数保留）。"""
        with self._lock:
            self._samples.clear()


class TimingRegistry:
    def __init__(self) -> None:
        self._stages = {
            STAGE_ACCEPT: StageStats(STAGE_ACCEPT),
            STAGE_FETCH: StageStats(STAGE_FETCH),
            STAGE_LEDGER: StageStats(STAGE_LEDGER),
        }
        self._lock = threading.Lock()

    def stage(self, name: str) -> StageStats:
        return self._stages[name]

    def record(self, name: str, ms: float) -> None:
        self._stages[name].record(ms)

    def snapshot(self) -> dict[str, dict[str, Any]]:
        return {name: st.snapshot() for name, st in self._stages.items()}

    def reset_windows(self) -> None:
        for st in self._stages.values():
            st.reset_window()


TIMING = TimingRegistry()


class stage_timer:
    """上下文管理器/装饰器：with stage_timer(STAGE_X): ... 记录毫秒耗时。"""

    def __init__(self, stage: str):
        self.stage = stage
        self.t0 = 0.0

    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        TIMING.record(self.stage, (time.perf_counter() - self.t0) * 1000.0)
        return False
