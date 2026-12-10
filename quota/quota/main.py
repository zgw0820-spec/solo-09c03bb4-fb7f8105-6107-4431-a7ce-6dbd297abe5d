"""配额切流服务入口：启动 DB 等待、队列、有序入账 worker、迁移监控、对账器与 HTTP。"""
from __future__ import annotations

import logging
import signal
import threading
import time

from .config import CONFIG
from . import db, reconcile
from .queue import build_queues
from .server import build_server
from .service import Service
from .worker import start_worker
from .migration import monitor_loop


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def main() -> None:
    setup_logging()
    log = logging.getLogger("quota.main")
    log.info("quota-cutover service starting (backend=%s, http=%s:%s)",
             CONFIG.queue_backend, CONFIG.http_host, CONFIG.http_port)

    db.wait_for_database(timeout_s=90)
    log.info("database connected: %s", CONFIG.database_url.split("@")[-1])

    # 已存在数据卷的幂等 schema 升级（queue_payload / 闸门索引）；全新库由 init SQL 建齐
    try:
        db.ensure_schema()
        log.info("schema ensured (queue_payload + gate indexes)")
    except Exception as e:  # noqa: BLE001
        log.warning("ensure_schema failed (continuing): %s", e)

    queues = build_queues()
    # 队列可达性仅告警（worker 会持续重连）
    for name, q in queues.items():
        for _ in range(30):
            if q.ping():
                log.info("queue %s reachable", name)
                break
            time.sleep(1)
        else:
            log.warning("queue %s not reachable at startup (worker will keep retrying)", name)

    worker = start_worker(queues)
    service = Service(queues, worker)

    stop_event = threading.Event()
    monitor = threading.Thread(
        target=monitor_loop,
        args=(stop_event, queues, CONFIG.monitor_interval),
        name="migration-monitor",
        daemon=True,
    )
    monitor.start()

    reconciler = threading.Thread(
        target=reconcile.reconciler_loop,
        args=(stop_event, CONFIG.reconcile_interval),
        name="reconciler",
        daemon=True,
    )
    reconciler.start()

    httpd = build_server(service)
    log.info("HTTP server listening on %s:%s (web console at /)",
             CONFIG.http_host, CONFIG.http_port)

    def _shutdown(signum, frame):  # noqa: ANN001
        log.info("received signal %s, shutting down", signum)
        stop_event.set()
        worker.stop()
        # shutdown() 必须在 serve_forever 所在线程之外调用，否则会同线程死锁
        threading.Thread(target=httpd.shutdown, name="http-shutdown", daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        stop_event.set()
        worker.stop()
        httpd.server_close()
        for q in queues.values():
            q.close()
        log.info("quota-cutover service stopped")


if __name__ == "__main__":
    main()
