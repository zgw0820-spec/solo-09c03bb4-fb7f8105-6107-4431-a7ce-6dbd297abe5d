"""切流状态机与迁移监控。

状态：
  STABLE_OLD       主队列 old
  CUTOVER_TO_NEW   已切 new 接新流量，old 作为 drain 队列排空
  STABLE_NEW       切往 new 完成，old 已排空并停止
  ROLLBACK_TO_OLD 已回退 old 接新流量，new 作为 drain 队列排空

完成判定（两个条件同时满足，杜绝“看到空列表”的竞态）：
  1) drain 队列 Redis 积压(pending+inflight) == 0；
  2) request_log 中 queue=drain 且 status='queued' 的行数 == 0
     （覆盖“事务已提交但尚未 RPUSH”的在途请求）。
完成后把 drain 队列登记为 stopped，并尽力调用 Docker API 停止对应容器。
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any

from . import db, dockerctl
from .queue import MessageQueue, QueueUnavailable

log = logging.getLogger("quota.migration")

STATE_STABLE_OLD = "STABLE_OLD"
STATE_CUTOVER_NEW = "CUTOVER_TO_NEW"
STATE_STABLE_NEW = "STABLE_NEW"
STATE_ROLLBACK_OLD = "ROLLBACK_TO_OLD"

MIGRATING_STATES = {STATE_CUTOVER_NEW, STATE_ROLLBACK_OLD}


class MigrationError(RuntimeError):
    def __init__(self, message: str, status_code: int = 409):
        super().__init__(message)
        self.status_code = status_code


def _event(conn, kind: str, state: str | None, primary: str | None,
           drain: str | None, detail: str | None = None) -> None:
    conn.execute(
        "INSERT INTO migration_events (kind, state, primary_q, drain_q, detail) "
        "VALUES (%s,%s,%s,%s,%s)",
        (kind, state, primary, drain, detail),
    )


def get_routing() -> dict[str, Any]:
    return db.fetch_one("SELECT * FROM routing WHERE id=1")


def recent_events(limit: int = 20) -> list[dict[str, Any]]:
    return db.fetch_all(
        "SELECT id, kind, state, primary_q, drain_q, detail, created_at "
        "FROM migration_events ORDER BY id DESC LIMIT %s",
        (limit,),
    )


def _ensure_queue_reachable(name: str, queues: dict[str, MessageQueue]) -> None:
    """切换前确保目标队列可用：必要时经 Docker API 启动容器，再等 Redis PING。"""
    ep_name = name
    q = queues[name]
    if q.ping():
        _set_registry_status(name, "active")
        return
    # 队列不可达：尝试启动容器（若挂了 docker socket）
    row = db.fetch_one("SELECT container_name FROM queue_registry WHERE queue_name=%s", (name,))
    container = (row or {}).get("container_name") or f"quota-mq-{name}"
    if dockerctl.docker_available():
        log.info("target queue %s unreachable, trying docker start %s", name, container)
        dockerctl.start_container(container)
        dockerctl.wait_until_running(container, timeout_s=15)
    deadline = time.time() + 20
    while time.time() < deadline:
        if q.ping():
            _set_registry_status(name, "active")
            _event_safe("queue_started", None, name, None, f"queue {name} reachable again")
            return
        time.sleep(0.5)
    raise MigrationError(f"目标队列 {name} 不可达，无法切换", status_code=503)


def _set_registry_status(name: str, status: str) -> None:
    try:
        with db.transaction() as conn:
            conn.execute(
                "UPDATE queue_registry SET status=%s WHERE queue_name=%s", (status, name)
            )
    except Exception:  # noqa: BLE001
        log.exception("update queue_registry %s -> %s failed", name, status)


def _event_safe(kind: str, state: str | None, primary: str | None,
                drain: str | None, detail: str | None = None) -> None:
    try:
        with db.transaction() as conn:
            _event(conn, kind, state, primary, drain, detail)
    except Exception:  # noqa: BLE001
        log.exception("write migration event failed: %s", kind)


def request_switch_to_new(queues: dict[str, MessageQueue]) -> dict[str, Any]:
    """网页「切往新队列」。"""
    current = get_routing()
    state = current["state"]
    if state == STATE_STABLE_NEW:
        return {"action": "noop", "state": state, "message": "当前已在新队列"}
    if state == STATE_CUTOVER_NEW:
        return {"action": "already_in_progress", "state": state,
                "message": "切往新队列正在进行，等待旧队列排空"}
    if state == STATE_ROLLBACK_OLD:
        raise MigrationError("正在回退到旧队列，请等待回退完成后再切往新队列")

    # 事务外先确保目标队列可达（可能需要 docker start + 等待 PING）
    _ensure_queue_reachable("new", queues)

    with db.transaction() as conn:
        r = conn.execute("SELECT * FROM routing WHERE id=1 FOR UPDATE").fetchone()
        if r["state"] != STATE_STABLE_OLD:
            # 并发请求已改变状态
            return {"action": "noop", "state": r["state"],
                    "message": f"状态已变为 {r['state']}，本次切换未重复执行"}
        conn.execute(
            "UPDATE routing SET primary_queue='new', state=%s, drain_queue='old', "
            "switch_started_at=now(), completed_at=NULL WHERE id=1",
            (STATE_CUTOVER_NEW,),
        )
        _event(conn, "switch_to_new_started", STATE_CUTOVER_NEW, "new", "old",
                "新请求切往 new；old 继续按流水号顺序排空")
    log.info("migration STARTED -> CUTOVER_TO_NEW (drain=old)")
    return {"action": "started", "state": STATE_CUTOVER_NEW,
            "primary_queue": "new", "drain_queue": "old"}


def request_rollback_to_old(queues: dict[str, MessageQueue]) -> dict[str, Any]:
    """网页「回退」。允许在 STABLE_NEW 或 CUTOVER_TO_NEW（新队列已接管）时发起。"""
    current = get_routing()
    state = current["state"]
    if state == STATE_STABLE_OLD:
        return {"action": "noop", "state": state, "message": "当前主队列已是旧队列"}
    if state == STATE_ROLLBACK_OLD:
        return {"action": "already_in_progress", "state": state,
                "message": "回退正在进行，等待新队列排空"}
    if state not in (STATE_STABLE_NEW, STATE_CUTOVER_NEW):
        raise MigrationError(f"当前状态 {state} 不允许回退")

    _ensure_queue_reachable("old", queues)

    with db.transaction() as conn:
        r = conn.execute("SELECT * FROM routing WHERE id=1 FOR UPDATE").fetchone()
        if r["state"] not in (STATE_STABLE_NEW, STATE_CUTOVER_NEW):
            return {"action": "noop", "state": r["state"],
                    "message": f"状态已变为 {r['state']}，本次回退未重复执行"}
        conn.execute(
            "UPDATE routing SET primary_queue='old', state=%s, drain_queue='new', "
            "switch_started_at=now(), completed_at=NULL WHERE id=1",
            (STATE_ROLLBACK_OLD,),
        )
        _event(conn, "rollback_to_old_started", STATE_ROLLBACK_OLD, "old", "new",
               "新请求回到 old；new 继续按流水号顺序排空")
    log.info("migration STARTED -> ROLLBACK_TO_OLD (drain=new)")
    return {"action": "started", "state": STATE_ROLLBACK_OLD,
            "primary_queue": "old", "drain_queue": "new"}


def queue_depth(queues: dict[str, MessageQueue], name: str) -> dict[str, int | bool | None]:
    q = queues[name]
    try:
        return {
            "pending": q.pending_len(),
            "inflight": q.inflight_len(),
            "dlq": q.dlq_len(),
            "backlog": q.backlog(),
            "ping": q.ping(),
        }
    except QueueUnavailable:
        return {"pending": None, "inflight": None, "dlq": None, "backlog": None, "ping": False}


def monitor_loop(stop_event: threading.Event, queues: dict[str, MessageQueue],
                 interval: float) -> None:
    """周期性检查迁移是否满足完成条件并落定状态、停止被废弃队列。"""
    while not stop_event.is_set():
        try:
            _tick(queues)
        except Exception as e:  # noqa: BLE001
            log.exception("migration monitor tick failed: %s", e)
        stop_event.wait(interval)


def _tick(queues: dict[str, MessageQueue]) -> None:
    r = get_routing()
    state = r["state"]
    if state not in MIGRATING_STATES:
        return
    drain = r["drain_queue"]
    if not drain:
        return

    depth = queue_depth(queues, drain)
    backlog = depth.get("backlog")
    if backlog is None or not depth.get("ping"):
        # 队列暂时不可达（可能正在被停止），下轮再判
        return

    pending_db = db.fetch_one(
        "SELECT COUNT(*) AS c FROM request_log WHERE queue_name=%s AND status='queued'",
        (drain,),
    )["c"]

    if int(backlog) != 0 or int(pending_db) != 0:
        return  # 仍在排空

    # 排空归零 → 迁移完成
    if state == STATE_CUTOVER_NEW:
        new_state, primary = STATE_STABLE_NEW, "new"
        kind = "switch_to_new_completed"
        detail = "旧队列积压与在途流水均归零，切往新队列完成"
        stop_name = "old"
    else:
        new_state, primary = STATE_STABLE_OLD, "old"
        kind = "rollback_to_old_completed"
        detail = "新队列积压与在途流水均归零，回退完成"
        stop_name = "new"

    with db.transaction() as conn:
        # 二次确认状态未被并发改动
        cur = conn.execute("SELECT state FROM routing WHERE id=1 FOR UPDATE").fetchone()
        if cur["state"] != state:
            return
        conn.execute(
            "UPDATE routing SET state=%s, primary_queue=%s, drain_queue=NULL, "
            "completed_at=now() WHERE id=1",
            (new_state, primary),
        )
        _event(conn, kind, new_state, primary, None, detail)
        conn.execute(
            "UPDATE queue_registry SET status='stopped' WHERE queue_name=%s", (stop_name,)
        )
        _event(conn, "queue_decommissioned", new_state, primary, stop_name,
               f"被废弃队列 {stop_name} 已排空归零，登记为 stopped")

    log.info("MIGRATION COMPLETED %s -> %s; decommission queue %s",
             state, new_state, stop_name)

    # 尽力真正停止容器（挂了 docker.sock 时）；失败不影响状态机
    row = db.fetch_one("SELECT container_name FROM queue_registry WHERE queue_name=%s",
                       (stop_name,))
    container = (row or {}).get("container_name") or f"quota-mq-{stop_name}"
    if dockerctl.docker_available():
        try:
            ok = dockerctl.stop_container(container)
            _event_safe("queue_container_stopped", new_state, primary, stop_name,
                        f"docker stop {container}: {'ok' if ok else 'failed/unknown'}")
        except Exception as e:  # noqa: BLE001
            log.warning("stop container %s failed: %s", container, e)
    else:
        log.info("docker socket unavailable; queue %s marked stopped at application level",
                 stop_name)
