"""配额切流服务配置（全部可经环境变量覆盖，便于 Compose 与本地验证）。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class QueueEndpoint:
    name: str
    host: str
    port: int
    container: str


@dataclass(frozen=True)
class Config:
    database_url: str = os.environ.get(
        "DATABASE_URL", "postgresql://quota:quota-pass@127.0.0.1:5432/quota"
    )
    http_host: str = os.environ.get("HTTP_HOST", "0.0.0.0")
    http_port: int = _int("HTTP_PORT", 8080)

    old = QueueEndpoint(
        name="old",
        host=os.environ.get("MQ_OLD_HOST", "mq-old"),
        port=_int("MQ_OLD_PORT", 6379),
        container=os.environ.get("MQ_OLD_CONTAINER", "quota-mq-old"),
    )
    new = QueueEndpoint(
        name="new",
        host=os.environ.get("MQ_NEW_HOST", "mq-new"),
        port=_int("MQ_NEW_PORT", 6379),
        container=os.environ.get("MQ_NEW_CONTAINER", "quota-mq-new"),
    )

    # redis=自研 RESP 客户端直连 Redis；memory=进程内队列（仅本地逻辑验证）
    queue_backend: str = os.environ.get("QUEUE_BACKEND", "redis").lower()
    docker_sock: str = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")

    worker_poll_interval: float = float(os.environ.get("WORKER_POLL_INTERVAL", "0.05"))
    # 每条消息入账后的额外延时（毫秒），仅用于压测/演示制造积压窗口；生产默认 0
    worker_message_delay_ms: float = float(os.environ.get("WORKER_MESSAGE_DELAY_MS", "0"))
    monitor_interval: float = float(os.environ.get("MONITOR_INTERVAL", "0.5"))
    reconcile_interval: float = float(os.environ.get("RECONCILE_INTERVAL", "3.0"))
    queue_connect_timeout: float = float(os.environ.get("QUEUE_CONNECT_TIMEOUT", "5"))
    max_attempts: int = _int("MAX_ATTEMPTS", 5)

    # ---- 在线加速模式（默认 original 原模式；可经 /api/mode 不重启切换） ----
    # 启动时的调度模式：original=原单线程全局最小 seq 调度；accelerated=空间并行+热点公平
    initial_mode: str = os.environ.get("INITIAL_SCHED_MODE", "original").lower()
    # 加速模式下并行入账线程数（不同空间可并行；同空间严格按 seq 串行/批序）
    accel_workers: int = _int("ACCEL_WORKERS", "12")
    # 加速模式下同一空间单事务内按 seq 顺序批量入账的最大笔数（1=逐笔事务）
    accel_batch: int = _int("ACCEL_BATCH", "8")
    # 热点空间判定阈值：某空间待入账超过该笔数即视为热点，调度器保证其他空间 lane 不被阻塞
    accel_hot_threshold: int = _int("ACCEL_HOT_THRESHOLD", "1500")
    # 加速调度器空闲轮询间隔（秒）；有任务完成时由 kick 事件即时唤醒
    accel_poll_interval: float = float(os.environ.get("ACCEL_POLL_INTERVAL", "0.02"))
    # 加速模式下队列-库一致性清扫（清理终态重复投递）的间隔（秒）
    accel_sweep_interval: float = float(os.environ.get("ACCEL_SWEEP_INTERVAL", "1.0"))

    def endpoint(self, name: str) -> QueueEndpoint:
        return self.old if name == "old" else self.new


CONFIG = Config()
