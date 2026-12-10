"""消息队列抽象层。

生产环境使用 Redis（两个独立容器 mq-old / mq-new），这里用极薄的 RESP
客户端实现所需的 List 命令（RPUSH / LRANGE / LLEN / LREM），不依赖第三方
redis 库；本地验证可切换到 MemoryQueue。

每个队列使用三个 List：
  quota:q:<name>:pending    待入账消息（尾部入队、按调度器选取具体 seq 后 LREM）
  quota:q:<name>:inflight  已从 pending 移除、正在入账的消息（成功后 LREM）
  quota:q:<name>:dlq        超过重试次数的死信
"""
from __future__ import annotations

import json
import socket
import threading
import time
from abc import ABC, abstractmethod
from typing import Any

from .config import QueueEndpoint


class QueueError(RuntimeError):
    pass


class QueueUnavailable(QueueError):
    pass


def encode_envelope(env: dict[str, Any]) -> str:
    return json.dumps(env, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def decode_envelope(raw: str | bytes) -> dict[str, Any]:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return json.loads(raw)


class MessageQueue(ABC):
    name: str

    @abstractmethod
    def rpush(self, raw: str) -> None: ...

    @abstractmethod
    def peek_all(self) -> list[str]:
        """返回 pending 中全部原始消息（按 List 顺序）。"""

    @abstractmethod
    def pending_len(self) -> int: ...

    @abstractmethod
    def inflight_len(self) -> int: ...

    @abstractmethod
    def dlq_len(self) -> int: ...

    @abstractmethod
    def backlog(self) -> int:
        """积压 = 待处理 + 处理中（DLQ 单独统计）。"""

    @abstractmethod
    def remove_exact(self, raw: str) -> int:
        """从 pending 精确删除一条相同载荷。"""

    @abstractmethod
    def push_inflight(self, raw: str) -> None: ...

    @abstractmethod
    def ack_inflight(self, raw: str) -> int: ...

    @abstractmethod
    def requeue(self, raw: str) -> None:
        """处理失败重试：放回 pending 尾部。"""

    @abstractmethod
    def dead_letter(self, raw: str) -> None: ...

    @abstractmethod
    def ping(self) -> bool: ...

    @abstractmethod
    def recover_inflight(self) -> int:
        """启动恢复：把 inflight 中遗留消息放回 pending 尾部，返回恢复条数。"""

    @abstractmethod
    def close(self) -> None: ...


class _RespConnection:
    """最小 RESP2 客户端：只支持本服务用到的命令，线程安全（串行化命令）。"""

    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        # RLock：command 持锁的异常路径会调用 close()（再次取锁），需可重入
        self._lock = threading.RLock()
        self._sock: socket.socket | None = None
        self._file = None

    def _connect(self) -> None:
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
            sock.settimeout(self.timeout)
            self._sock = sock
            self._file = sock.makefile("rb")
        except OSError as e:
            self._sock = None
            self._file = None
            raise QueueUnavailable(f"cannot connect to {self.host}:{self.port}: {e}") from e

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                try:
                    self._file.close()
                except Exception:
                    pass
            if self._sock is not None:
                try:
                    self._sock.close()
                except Exception:
                    pass
            self._file = None
            self._sock = None

    def _read_reply(self) -> Any:
        assert self._file is not None
        line = self._file.readline()
        if not line:
            raise QueueUnavailable("connection closed by redis")
        prefix = chr(line[0])
        payload = line[1:-2]  # 去掉 \r\n
        if prefix == "+":
            return payload.decode("utf-8")
        if prefix == "-":
            raise QueueError(payload.decode("utf-8", "replace"))
        if prefix == ":":
            return int(payload)
        if prefix == "$":
            length = int(payload)
            if length == -1:
                return None
            data = self._file.read(length)
            self._file.read(2)  # 尾部 CRLF
            return data
        if prefix == "*":
            count = int(payload)
            if count == -1:
                return None
            return [self._read_reply() for _ in range(count)]
        raise QueueError(f"unknown RESP reply prefix: {prefix!r}")

    def command(self, *args: str | int) -> Any:
        with self._lock:
            if self._sock is None:
                self._connect()
            try:
                parts = [f"*{len(args)}\r\n".encode()]
                for arg in args:
                    if isinstance(arg, int):
                        arg = str(arg)
                    data = arg.encode("utf-8")
                    parts.append(b"$" + str(len(data)).encode() + b"\r\n" + data + b"\r\n")
                assert self._sock is not None
                self._sock.sendall(b"".join(parts))
                return self._read_reply()
            except (OSError, QueueError) as e:
                # 连接类错误：丢弃连接，下次命令重连；命令错误直接上抛
                if isinstance(e, QueueUnavailable):
                    raise
                self.close()
                if isinstance(e, QueueError):
                    raise
                raise QueueUnavailable(f"redis command failed: {e}") from e


class RedisQueue(MessageQueue):
    def __init__(self, endpoint: QueueEndpoint, timeout: float = 5.0):
        self.name = endpoint.name
        self._ep = endpoint
        self._conn = _RespConnection(endpoint.host, endpoint.port, timeout)
        self._k_pending = f"quota:q:{self.name}:pending"
        self._k_inflight = f"quota:q:{self.name}:inflight"
        self._k_dlq = f"quota:q:{self.name}:dlq"

    def rpush(self, raw: str) -> None:
        self._conn.command("RPUSH", self._k_pending, raw)

    def peek_all(self) -> list[str]:
        rows = self._conn.command("LRANGE", self._k_pending, 0, -1) or []
        return [r.decode("utf-8") if isinstance(r, bytes) else str(r) for r in rows]

    def pending_len(self) -> int:
        return int(self._conn.command("LLEN", self._k_pending) or 0)

    def inflight_len(self) -> int:
        return int(self._conn.command("LLEN", self._k_inflight) or 0)

    def dlq_len(self) -> int:
        return int(self._conn.command("LLEN", self._k_dlq) or 0)

    def backlog(self) -> int:
        return self.pending_len() + self.inflight_len()

    def remove_exact(self, raw: str) -> int:
        return int(self._conn.command("LREM", self._k_pending, 1, raw) or 0)

    def push_inflight(self, raw: str) -> None:
        self._conn.command("RPUSH", self._k_inflight, raw)

    def ack_inflight(self, raw: str) -> int:
        return int(self._conn.command("LREM", self._k_inflight, 1, raw) or 0)

    def requeue(self, raw: str) -> None:
        # 先确认 inflight 中移除（由调用方 ack），再回到 pending 尾部
        self._conn.command("RPUSH", self._k_pending, raw)

    def dead_letter(self, raw: str) -> None:
        self._conn.command("RPUSH", self._k_dlq, raw)

    def ping(self) -> bool:
        try:
            return self._conn.command("PING") == "PONG"
        except Exception:  # noqa: BLE001
            return False

    def recover_inflight(self) -> int:
        rows = self._conn.command("LRANGE", self._k_inflight, 0, -1) or []
        count = 0
        for r in rows:
            raw = r.decode("utf-8") if isinstance(r, bytes) else str(r)
            # 先从 inflight 删除，再放回 pending；入账幂等，重复无妨
            self._conn.command("LREM", self._k_inflight, 1, raw)
            self._conn.command("RPUSH", self._k_pending, raw)
            count += 1
        return count

    def close(self) -> None:
        self._conn.close()


class MemoryQueue(MessageQueue):
    """进程内队列，语义与 RedisQueue 对齐，供本地/单元验证使用。"""

    def __init__(self, name: str):
        self.name = name
        self._lock = threading.RLock()
        self._pending: list[str] = []
        self._inflight: list[str] = []
        self._dlq: list[str] = []
        self._down = False

    def set_down(self, down: bool) -> None:
        self._down = down

    def rpush(self, raw: str) -> None:
        with self._lock:
            if self._down:
                raise QueueUnavailable(f"memory queue {self.name} is down")
            self._pending.append(raw)

    def peek_all(self) -> list[str]:
        with self._lock:
            return list(self._pending)

    def pending_len(self) -> int:
        with self._lock:
            return len(self._pending)

    def inflight_len(self) -> int:
        with self._lock:
            return len(self._inflight)

    def dlq_len(self) -> int:
        with self._lock:
            return len(self._dlq)

    def backlog(self) -> int:
        with self._lock:
            return len(self._pending) + len(self._inflight)

    def remove_exact(self, raw: str) -> int:
        with self._lock:
            try:
                self._pending.remove(raw)
                return 1
            except ValueError:
                return 0

    def push_inflight(self, raw: str) -> None:
        with self._lock:
            self._inflight.append(raw)

    def ack_inflight(self, raw: str) -> int:
        with self._lock:
            try:
                self._inflight.remove(raw)
                return 1
            except ValueError:
                return 0

    def requeue(self, raw: str) -> None:
        with self._lock:
            self._pending.append(raw)

    def dead_letter(self, raw: str) -> None:
        with self._lock:
            self._dlq.append(raw)

    def ping(self) -> bool:
        return not self._down

    def recover_inflight(self) -> int:
        with self._lock:
            items = list(self._inflight)
            self._inflight.clear()
            self._pending.extend(items)
            return len(items)

    def close(self) -> None:
        with self._lock:
            self._down = True


def build_queues(backend: str | None = None) -> dict[str, MessageQueue]:
    from .config import CONFIG

    backend = (backend or CONFIG.queue_backend).lower()
    if backend == "memory":
        return {"old": MemoryQueue("old"), "new": MemoryQueue("new")}
    if backend == "redis":
        return {
            "old": RedisQueue(CONFIG.old, CONFIG.queue_connect_timeout),
            "new": RedisQueue(CONFIG.new, CONFIG.queue_connect_timeout),
        }
    raise ValueError(f"unknown queue backend: {backend}")
