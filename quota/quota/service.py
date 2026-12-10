"""业务服务层：请求受理/幂等入队、状态聚合、流水查询。"""
from __future__ import annotations

import logging
import threading
from datetime import datetime
from typing import Any

from . import db, migration, reconcile
from .queue import MessageQueue, QueueUnavailable, encode_envelope

log = logging.getLogger("quota.service")

ACTIONS = ("reserve", "writeoff", "release")
MAX_AMOUNT = 10**15

# 动作别名（归一化到标准三动作）；兼容常见英文写法与中文动作名
_ACTION_ALIASES: dict[str, str] = {}
for _std, _aliases in {
    "reserve": ["reserve", "reservation", "preoccupy", "pre_occupy", "pre-occupy",
                "lock", "locked", "freeze", "预占", "预留", "冻结"],
    "writeoff": ["writeoff", "write_off", "write-off", "write off", "checkoff",
                 "writeofff", "consume", "consumption", "occupy", "occupied",
                 "settle", "settlement", "deduct", "核销", "核销入账", "实占", "占用"],
    "release": ["release", "released", "cancel", "cancelled", "refund", "unlock",
                "unfreeze", "return", "释放", "退回", "退还", "解冻"],
}.items():
    for _a in _aliases:
        _ACTION_ALIASES[_a.strip().lower().replace("-", "_").replace(" ", "_")] = _std


def _pick(payload: dict[str, Any], *keys: str) -> Any:
    for k in keys:
        if k in payload and payload[k] is not None and payload[k] != "":
            return payload[k]
    return None


def _normalize_action(raw: Any) -> str | None:
    if raw is None:
        return None
    key = str(raw).strip().lower().replace("-", "_").replace(" ", "_")
    if key in ACTIONS:
        return key
    return _ACTION_ALIASES.get(key)


def _coerce_amount(raw: Any) -> int | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float):
        return int(raw) if raw.is_integer() else None
    if isinstance(raw, str):
        s = raw.strip()
        try:
            return int(s)
        except ValueError:
            try:
                f = float(s)
                return int(f) if f.is_integer() else None
            except ValueError:
                return None
    return None


class ServiceError(RuntimeError):
    def __init__(self, status_code: int, code: str, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    return value


class Service:
    def __init__(self, queues: dict[str, MessageQueue], worker: Any):
        self.queues = queues
        self.worker = worker
        # 与 worker 内的顺序保证配合：串行化“分配流水号 -> 写流水 -> 入队”，
        # 使每个队列内的 RPUSH 顺序与 seq 分配顺序一致。
        self.submit_lock = threading.Lock()

    # ------------------------------------------------------------- submit
    def submit_request(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise ServiceError(400, "BAD_REQUEST", "请求体必须是 JSON 对象")

        request_no = _pick(payload, "request_no", "requestNo", "req_no", "reqNo",
                           "request_id", "requestId", "req_id", "reqId",
                           "idempotency_key", "idempotencyKey", "request_num")
        space_id = _pick(payload, "space_id", "spaceId", "space", "space_no",
                         "spaceNo", "space_code", "spaceCode", "spaceid")
        session_id = _pick(payload, "session_id", "sessionId", "session", "session_no",
                          "sessionNo", "session_code", "sessionCode", "sessionid", "sess")
        action_raw = _pick(payload, "action", "action_type", "actionType", "type",
                           "op", "operation", "act")
        amount_raw = _pick(payload, "amount", "quota", "value", "num", "quantity",
                           "qty", "size", "amt", "count", "volume")

        if not isinstance(request_no, str) or not request_no.strip():
            raise ServiceError(400, "MISSING_REQUEST_NO", "缺少 request_no（请求号）")
        request_no = request_no.strip()[:128]
        if not isinstance(space_id, str) or not space_id.strip():
            raise ServiceError(400, "MISSING_SPACE_ID", "缺少 space_id（空间号）")
        space_id = space_id.strip()[:64]
        if not isinstance(session_id, str) or not session_id.strip():
            raise ServiceError(400, "MISSING_SESSION_ID", "缺少 session_id（会话号）")
        session_id = session_id.strip()[:128]
        action = _normalize_action(action_raw)
        if action is None:
            raise ServiceError(400, "BAD_ACTION",
                                f"action 必须是 {ACTIONS} 之一（reserve/writeoff/release，"
                                "亦接受 预占/核销/释放 等别名）")
        amount = _coerce_amount(amount_raw)
        if amount is None:
            raise ServiceError(400, "BAD_AMOUNT", "amount 必须是整数")
        if amount < 0 or amount > MAX_AMOUNT:
            raise ServiceError(400, "BAD_AMOUNT", f"amount 须在 0..{MAX_AMOUNT} 之间")
        if action == "reserve" and amount <= 0:
            raise ServiceError(400, "BAD_AMOUNT", "预占 reserve 的 amount 必须大于 0")

        with self.submit_lock:
            with db.transaction() as conn:
                # 路由行加锁：与切流翻转互斥，保证 queue 归属与切流线性一致
                routing = conn.execute(
                    "SELECT primary_queue FROM routing WHERE id=1 FOR UPDATE"
                ).fetchone()
                current_queue = routing["primary_queue"]

                existing = conn.execute(
                    "SELECT seq, queue_name, enqueued_at, status FROM request_log "
                    "WHERE request_no=%s",
                    (request_no,),
                ).fetchone()

                if existing is not None:
                    # 同请求号重试：返回原流水号；已入队则绝不重复入队
                    seq = int(existing["seq"])
                    qname = existing["queue_name"]
                    duplicate = True
                    row_status = existing["status"]
                    need_enqueue = existing["enqueued_at"] is None
                else:
                    seq = int(conn.execute("SELECT nextval('request_seq') AS s").fetchone()["s"])
                    conn.execute(
                        "INSERT INTO request_log "
                        "(seq, request_no, space_id, session_id, action, amount, queue_name, status) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,'queued')",
                        (seq, request_no, space_id, session_id, action, amount, current_queue),
                    )
                    qname = current_queue
                    duplicate = False
                    row_status = "queued"
                    need_enqueue = True

            # 事务已提交：投递到对应队列（仍持 submit_lock，保证入队序 == seq 序）
            if need_enqueue:
                envelope = {
                    "v": 1,
                    "seq": seq,
                    "request_no": request_no,
                    "space_id": space_id,
                    "session_id": session_id,
                    "action": action,
                    "amount": amount,
                    "ts": datetime.utcnow().isoformat() + "Z",
                }
                try:
                    self.queues[qname].rpush(encode_envelope(envelope))
                except QueueUnavailable as e:
                    # 流水已落库但未入队；客户端用同一 request_no 重试时会补投
                    log.warning("enqueue seq=%s to %s failed: %s", seq, qname, e)
                    raise ServiceError(503, "QUEUE_UNAVAILABLE",
                                       f"队列 {qname} 暂不可用，可用同一请求号重试：{e}")
                with db.transaction() as conn:
                    conn.execute(
                        "UPDATE request_log SET enqueued_at=now() WHERE seq=%s", (seq,)
                    )

        log.info("accepted request_no=%s seq=%s queue=%s duplicate=%s %s/%s %s amount=%s",
                 request_no, seq, qname, duplicate, space_id, session_id, action, amount)
        return {
            "ok": True,
            "seq": seq,
            "sequence_no": seq,
            "serial": seq,
            "request_no": request_no,
            "queue": qname,
            "queue_name": qname,
            "duplicate": duplicate,
            "status": row_status,
        }

    # ------------------------------------------------------------- queries
    def get_request(self, request_no: str) -> dict[str, Any] | None:
        row = db.fetch_one("SELECT * FROM request_log WHERE request_no=%s", (request_no,))
        return jsonable(dict(row)) if row else None

    def get_by_seq(self, seq: int) -> dict[str, Any] | None:
        row = db.fetch_one("SELECT * FROM request_log WHERE seq=%s", (seq,))
        return jsonable(dict(row)) if row else None

    def query_journal(self, params: dict[str, str]) -> dict[str, Any]:
        where: list[str] = []
        args: list[Any] = []
        if params.get("space_id"):
            where.append("space_id = %s")
            args.append(params["space_id"].strip())
        if params.get("seq"):
            try:
                where.append("seq = %s")
                args.append(int(params["seq"]))
            except ValueError:
                raise ServiceError(400, "BAD_SEQ", "seq 必须是整数")
        if params.get("request_no"):
            where.append("request_no = %s")
            args.append(params["request_no"].strip())
        if params.get("action"):
            if params["action"] not in ACTIONS:
                raise ServiceError(400, "BAD_ACTION", f"action 必须是 {ACTIONS} 之一")
            where.append("action = %s")
            args.append(params["action"])
        if params.get("status"):
            if params["status"] not in ("queued", "accepted", "rejected", "failed"):
                raise ServiceError(400, "BAD_STATUS", "status 非法")
            where.append("status = %s")
            args.append(params["status"])

        try:
            limit = min(max(int(params.get("limit", "100")), 1), 500)
        except ValueError:
            raise ServiceError(400, "BAD_LIMIT", "limit 必须是整数")
        try:
            offset = max(int(params.get("offset", "0")), 0)
        except ValueError:
            raise ServiceError(400, "BAD_OFFSET", "offset 必须是整数")
        order = "DESC" if params.get("order", "asc").lower() == "desc" else "ASC"

        where_sql = ("WHERE " + " AND ".join(where)) if where else ""
        total = db.fetch_one(f"SELECT COUNT(*) AS c FROM request_log {where_sql}", args)["c"]
        items = db.fetch_all(
            f"SELECT * FROM request_log {where_sql} ORDER BY seq {order} "
            "LIMIT %s OFFSET %s",
            args + [limit, offset],
        )
        return {"total": int(total), "limit": limit, "offset": offset,
                "items": [jsonable(dict(r)) for r in items]}

    def list_spaces(self) -> list[dict[str, Any]]:
        rows = db.fetch_all(
            """
            SELECT s.space_id, s.quota_limit, s.used_amount, s.reserved_amount,
                   (s.quota_limit - s.used_amount - s.reserved_amount) AS available,
                   (SELECT COUNT(*) FROM sessions sess WHERE sess.space_id=s.space_id
                      AND sess.status='reserved') AS active_sessions,
                   s.updated_at
            FROM space_quota s ORDER BY s.space_id
            """
        )
        return jsonable([dict(r) for r in rows])

    # ------------------------------------------------------------- dashboard
    def build_state(self) -> dict[str, Any]:
        routing = migration.get_routing()
        routing = jsonable(dict(routing)) if routing else None

        registry = {r["queue_name"]: dict(r)
                    for r in db.fetch_all("SELECT * FROM queue_registry")}

        queues_state: dict[str, Any] = {}
        for name in ("old", "new"):
            depth = migration.queue_depth(self.queues, name)
            reg = registry.get(name, {})
            counts = db.fetch_one(
                "SELECT COUNT(*) AS rows_total, "
                "COUNT(*) FILTER (WHERE status='queued') AS db_queued, "
                "COUNT(*) FILTER (WHERE status='accepted') AS db_accepted, "
                "COUNT(*) FILTER (WHERE status='rejected') AS db_rejected, "
                "COUNT(*) FILTER (WHERE status='failed') AS db_failed "
                "FROM request_log WHERE queue_name=%s",
                (name,),
            )
            queues_state[name] = {
                "name": name,
                "host": reg.get("host"),
                "port": reg.get("port"),
                "container": reg.get("container_name"),
                "registry_status": reg.get("status"),
                **depth,
                "db_rows": int(counts["rows_total"]),
                "db_queued": int(counts["db_queued"]),
                "db_accepted": int(counts["db_accepted"]),
                "db_rejected": int(counts["db_rejected"]),
                "db_failed": int(counts["db_failed"]),
            }

        totals = db.fetch_one(
            "SELECT COUNT(*) AS submitted, "
            "COUNT(*) FILTER (WHERE status='queued') AS queued, "
            "COUNT(*) FILTER (WHERE status='accepted') AS accepted, "
            "COUNT(*) FILTER (WHERE status='rejected') AS rejected, "
            "COUNT(*) FILTER (WHERE status='failed') AS failed, "
            "COALESCE(MAX(seq),0) AS max_seq "
            "FROM request_log"
        )
        seq_val = db.fetch_one("SELECT last_value AS v FROM request_seq")
        events = [jsonable(dict(e)) for e in migration.recent_events(15)]
        recon = reconcile.get_snapshot()
        recon_map = {sp["space_id"]: sp for sp in recon.get("spaces", [])}

        # 空间余额一律取实时库值（保证操作后立即查询到最新余额）；
        # 重算/差异等对账字段用后台对账快照增强（周期刷新，可用 /api/reconcile 立即刷新）。
        spaces: list[dict[str, Any]] = []
        for row in self.list_spaces():
            enr = recon_map.get(row["space_id"], {})
            spaces.append({
                "space_id": row["space_id"],
                "quota_limit": int(row["quota_limit"]),
                "used": int(row["used_amount"]),
                "reserved": int(row["reserved_amount"]),
                "available": int(row["available"]),
                "active_sessions": int(row["active_sessions"]),
                "calc_used": enr.get("calc_used", int(row["used_amount"])),
                "calc_reserved": enr.get("calc_reserved", int(row["reserved_amount"])),
                "replay_used": enr.get("replay_used", int(row["used_amount"])),
                "replay_reserved": enr.get("replay_reserved", int(row["reserved_amount"])),
                "session_used": enr.get("session_used", int(row["used_amount"])),
                "session_reserved": enr.get("session_reserved", int(row["reserved_amount"])),
                "diff": enr.get("diff", 0),
                "ok": enr.get("ok", True),
            })

        return {
            "ok": True,
            "server_time": datetime.utcnow().isoformat() + "Z",
            "current_queue": routing["primary_queue"] if routing else None,
            "primary_queue": routing["primary_queue"] if routing else None,
            "migration_state": routing["state"] if routing else None,
            "drain_queue": routing["drain_queue"] if routing else None,
            "switch_started_at": routing["switch_started_at"] if routing else None,
            "completed_at": routing["completed_at"] if routing else None,
            "queues": queues_state,
            "counters": {
                "submitted": int(totals["submitted"]),
                "queued": int(totals["queued"]),
                "accepted": int(totals["accepted"]),
                "rejected": int(totals["rejected"]),
                "failed": int(totals["failed"]),
                "max_seq": int(totals["max_seq"]),
                "seq_last_value": int(seq_val["v"]) if seq_val else None,
                "worker_applied": self.worker.applied,
                "worker_accepted": self.worker.accepted,
                "worker_rejected": self.worker.rejected,
                "worker_duplicates": self.worker.duplicates,
                "worker_errors": self.worker.errors,
                "worker_dlq": self.worker.dlq,
                "last_seq": self.worker.last_seq,
                "last_processed_at": self.worker.last_processed_at,
                "worker_alive": self.worker.thread is not None and self.worker.thread.is_alive(),
            },
            "reconcile": recon,
            "spaces": spaces,
            "events": events,
        }

    def run_reconcile(self) -> dict[str, Any]:
        return reconcile.compute_reconciliation()

    def switch_to_new(self) -> dict[str, Any]:
        return migration.request_switch_to_new(self.queues)

    def rollback_to_old(self) -> dict[str, Any]:
        return migration.request_rollback_to_old(self.queues)

    def set_queue_lifecycle(self, name: str, action: str) -> dict[str, Any]:
        if name not in ("old", "new"):
            raise ServiceError(400, "BAD_QUEUE", "队列名必须是 old/new")
        q = self.queues[name]
        if action == "stop":
            ok_docker = False
            from . import dockerctl
            row = db.fetch_one("SELECT container_name FROM queue_registry WHERE queue_name=%s",
                               (name,))
            container = (row or {}).get("container_name") or f"quota-mq-{name}"
            if dockerctl.docker_available():
                ok_docker = dockerctl.stop_container(container)
            with db.transaction() as conn:
                conn.execute("UPDATE queue_registry SET status='stopped' WHERE queue_name=%s",
                             (name,))
                migration._event(conn, "manual_queue_stop", None, None, name,
                                 f"manual stop, docker_ok={ok_docker}")
            return {"ok": True, "queue": name, "status": "stopped", "docker_stopped": ok_docker}
        if action == "start":
            from . import dockerctl
            ok_docker = False
            row = db.fetch_one("SELECT container_name FROM queue_registry WHERE queue_name=%s",
                               (name,))
            container = (row or {}).get("container_name") or f"quota-mq-{name}"
            if dockerctl.docker_available():
                ok_docker = dockerctl.start_container(container)
                dockerctl.wait_until_running(container, 15)
            # 等 ping
            for _ in range(40):
                if q.ping():
                    break
                import time as _t
                _t.sleep(0.5)
            with db.transaction() as conn:
                conn.execute("UPDATE queue_registry SET status='active' WHERE queue_name=%s",
                             (name,))
                migration._event(conn, "manual_queue_start", None, None, name,
                                 f"manual start, docker_ok={ok_docker}")
            return {"ok": True, "queue": name, "status": "active",
                    "ping": q.ping(), "docker_started": ok_docker}
        raise ServiceError(400, "BAD_ACTION", "lifecycle action 必须是 start/stop")
