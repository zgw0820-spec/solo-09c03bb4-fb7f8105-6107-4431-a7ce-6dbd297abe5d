"""经 /var/run/docker.sock 对新旧 MQ 容器做尽力而为的启停。

没有 Docker socket（例如本地直接跑验证）时所有调用静默降级为 no-op，
切流状态机只依赖数据库与队列积压，不依赖本模块。
"""
from __future__ import annotations

import http.client
import json
import logging
import os
import socket
from typing import Any

from .config import CONFIG

log = logging.getLogger("quota.docker")


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, sock_path: str, timeout: float = 8.0):
        super().__init__("docker.local", timeout=timeout)
        self._sock_path = sock_path

    def connect(self) -> None:  # type: ignore[override]
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._sock_path)
        self.sock = sock


def _call(method: str, path: str, body: dict | None = None, timeout: float = 8.0) -> tuple[int, bytes] | None:
    sock_path = CONFIG.docker_sock
    if not sock_path or not os.path.exists(sock_path):
        return None
    conn = _UnixHTTPConnection(sock_path, timeout=timeout)
    try:
        payload = json.dumps(body).encode() if body is not None else None
        headers = {}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        # 不手动设 Host：http.client 会以 Unix 连接名生成 Host，Docker Engine 接受
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, data
    except Exception as e:  # noqa: BLE001
        log.warning("docker api %s %s failed: %s", method, path, e)
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def docker_available() -> bool:
    return bool(CONFIG.docker_sock) and os.path.exists(CONFIG.docker_sock)


def is_running(container: str) -> bool | None:
    """返回 True/False；Docker 不可用或查询失败返回 None（未知）。"""
    res = _call("GET", f"/containers/{container}/json")
    if res is None:
        return None
    status, data = res
    if status != 200:
        return None
    try:
        return bool(json.loads(data).get("State", {}).get("Running"))
    except Exception:
        return None


def start_container(container: str) -> bool:
    res = _call("POST", f"/containers/{container}/start")
    if res is None:
        return False
    status, _ = res
    # 204 已启动；304 已在运行
    ok = status in (204, 304)
    log.info("docker start %s -> %s", container, status)
    return ok


def stop_container(container: str, timeout_s: int = 10) -> bool:
    res = _call("POST", f"/containers/{container}/stop?t={timeout_s}")
    if res is None:
        return False
    status, _ = res
    # 204 已停止；304 本来就停了
    ok = status in (204, 304)
    log.info("docker stop %s -> %s", container, status)
    return ok


def wait_until_running(container: str, timeout_s: float = 20.0) -> bool:
    import time

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if is_running(container):
            return True
        time.sleep(0.5)
    return False
