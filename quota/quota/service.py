"""业务服务层：请求受理/幂等入队、状态聚合、流水查询、在线模式切换、混合突发。"""
from __future__ import annotations

import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

from . import db, migration, reconcile
from .queue import MessageQueue, QueueUnavailable, encode_envelope
from .timing import STAGE_ACCEPT, TIMING

log = logging.getLogger("quota.service")

# 进程启动时刻（/api/state 的 uptime 基准；PID 用 os.getpid()）
SERVICE_STARTED_AT = time.time()

ACTIONS = ("reserve", "writeoff", "release")
MAX_AMOUNT = 10**15

# 单热点混杂多空间突发的默认参数（金额取 1，保证各预置空间额度充足）
DEFAULT_HOT_SPACE = "space-zeta"
DEFAULT_OTHER_SPACES = ["space-alpha", "space-beta", "space-gamma",
                        "space-delta", "space-epsilon"]
DEFAULT_HOT_COUNT = 2200      # > ACCEL_HOT_THRESHOLD(1500)
DEFAULT_OTHER_COUNT = 120    # 每个其他空间
DEFAULT_BURST_CONCURRENCY = 32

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


class MixedBurstManager:
    """服务端发起的「单热点空间 + 多其他空间」混杂突发（后台线程并发受理）。

    进度（planned/submitted/errors/per_space/status）通过 /api/state 的 burst 字段
    与 GET /api/burst 暴露给网页轮询；同一时刻只允许一个突发任务，重复触发返回
    already_running（幂等，不会叠加流量）。
    """

    def __init__(self, service: "Service"):
        self.service = service
        self._lock = threading.Lock()
        self.job: dict[str, Any] | None = None

    def start(self, params: dict[str, Any]) -> dict[str, Any]:
        cfg = parse_burst_params(params)
        with self._lock:
            if self.job is not None and self.job.get("status") == "running":
                return {"ok": True, "action": "already_running", "burst": self.public_job()}
            job = {
                "id": f"MIXED-BURST-{time.time_ns()}",
                "status": "running",
                "started_at": datetime.utcnow().isoformat() + "Z",
                "finished_at": None,
                "error": None,
                "params": cfg["params_view"],
                "hot_space": cfg["hot_space"],
                "other_spaces": cfg["other_spaces"],
                "amount": cfg["amount"],
                "planned": cfg["total"],
                "submitted": 0,
                "errors": 0,
                "per_space": {sp: {"planned": n, "submitted": 0, "errors": 0}
                              for sp, n in cfg["space_plan"].items()},
            }
            self.job = job
        t = threading.Thread(target=self._run, args=(job["id"], cfg),
                             name="mixed-burst", daemon=True)
        t.start()
        log.info("mixed burst started: id=%s hot=%s hot_n=%s others=%s x%s total=%s",
                 job["id"], cfg["hot_space"], cfg["space_plan"].get(cfg["hot_space"]),
                 cfg["other_spaces"], cfg["other_count"], cfg["total"])
        return {"ok": True, "action": "started", "burst": self.public_job()}

    def _run(self, job_id: str, cfg: dict[str, Any]) -> None:
        job = self.job
        assert job is not None
        run_tag = job_id.replace("MIXED-BURST-", "MB")
        payloads: list[dict[str, Any]] = []
        for sp, n in cfg["space_plan"].items():
            is_hot = sp == cfg["hot_space"]
            prefix = "HOT" if is_hot else "MIX"
            for i in range(n):
                payloads.append({
                    "space_id": sp,
                    "session_id": f"{run_tag}-{prefix}-{sp.replace('space-', '')}-s{i}",
                    "action": "reserve",
                    "amount": cfg["amount"],
                    "request_no": f"{job_id}-{prefix}-{sp}-{i}",
                })

        def _one(p: dict[str, Any]) -> None:
            sp = p["space_id"]
            try:
                self.service.submit_request(p)
                with self._lock:
                    job["submitted"] += 1
                    job["per_space"][sp]["submitted"] += 1
            except Exception as e:  # noqa: BLE001
                with self._lock:
                    job["errors"] += 1
                    job["per_space"][sp]["errors"] += 1
                log.warning("mixed burst submit failed %s: %s", p.get("request_no"), e)

        try:
            with ThreadPoolExecutor(max_workers=cfg["concurrency"],
                                    thread_name_prefix="burst-submit") as pool:
                list(pool.map(_one, payloads))
            with self._lock:
                job["status"] = "done" if job["errors"] == 0 else "done_with_errors"
                job["finished_at"] = datetime.utcnow().isoformat() + "Z"
            log.info("mixed burst finished: id=%s submitted=%s/%s errors=%s",
                     job_id, job["submitted"], job["planned"], job["errors"])
        except Exception as e:  # noqa: BLE001
            with self._lock:
                job["status"] = "error"
                job["error"] = str(e)
                job["finished_at"] = datetime.utcnow().isoformat() + "Z"
            log.exception("mixed burst %s failed", job_id)

    def public_job(self) -> dict[str, Any] | None:
        with self._lock:
            return jsonable(dict(self.job)) if self.job else None

    def latest(self) -> dict[str, Any] | None:
        return self.public_job()


def _as_int(raw: Any, default: int, lo: int, hi: int) -> int:
    try:
        v = int(raw)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, v))


def _as_space_list(raw: Any) -> list[str] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        items = [x.strip() for x in raw.split(",")]
    elif isinstance(raw, (list, tuple)):
        items = [str(x).strip() for x in raw]
    else:
        return None
    out: list[str] = []
    for x in items:
        if x and x not in out:
            out.append(x[:64])
    return out or None


def parse_burst_params(params: dict[str, Any]) -> dict[str, Any]:
    """解析 /api/burst/mixed 参数（兼容多种字段名），返回执行配置。"""
    hot_space = _pick(params, "hot_space", "hotSpace", "hot", "hot_space_id",
                      "hotspace", "target_space", "space") or DEFAULT_HOT_SPACE
    hot_space = str(hot_space).strip()[:64]
    hot_count = _as_int(_pick(params, "hot_count", "hot_n", "hot_size", "hot_total",
                              "hot_num", "hot"), DEFAULT_HOT_COUNT, 1, 20000)
    other_count = _as_int(_pick(params, "other_count", "other_n", "normal_count",
                                "per_space", "other_size", "mixed_count"),
                          DEFAULT_OTHER_COUNT, 0, 5000)
    explicit_others = _as_space_list(_pick(params, "other_spaces", "otherSpaces",
                                           "mixed_spaces", "spaces", "other_space"))
    if explicit_others is not None:
        other_spaces = [s for s in explicit_others if s != hot_space]
    else:
        other_spaces = [s for s in DEFAULT_OTHER_SPACES if s != hot_space]
    amount = _as_int(_pick(params, "amount", "value", "quota"), 1, 1, 10**6)
    concurrency = _as_int(_pick(params, "concurrency", "workers", "threads"),
                          DEFAULT_BURST_CONCURRENCY, 1, 128)

    space_plan: dict[str, int] = {hot_space: hot_count}
    for sp in other_spaces:
        space_plan[sp] = other_count
    total = sum(space_plan.values())
    params_view = {
        "hot_space": hot_space, "hot_count": hot_count,
        "other_spaces": other_spaces, "other_count": other_count,
        "amount": amount, "concurrency": concurrency,
    }
    return {"hot_space": hot_space, "other_spaces": other_spaces,
            "hot_count": hot_count, "other_count": other_count,
            "amount": amount, "concurrency": concurrency,
            "space_plan": space_plan, "total": total, "params_view": params_view}


class Service:
    def __init__(self, queues: dict[str, MessageQueue], worker: Any):
        self.queues = queues
        self.worker = worker
        # 与 worker 内的顺序保证配合：串行化“分配流水号 -> 写流水 -> 入队”，
        # 使每个队列内的 RPUSH 顺序与 seq 分配顺序一致。
        self.submit_lock = threading.Lock()
        self.bursts = MixedBurstManager(self)

    # ------------------------------------------------------------- submit
    def submit_request(self, payload: dict[str, Any]) -> dict[str, Any]:
        # 三段耗时之一：受理入队（参数归一化 + 流水号 + 落库 + RPUSH + enqueued 标记）
        t0 = time.perf_counter()
        try:
            return self._submit_request(payload)
        finally:
            TIMING.record(STAGE_ACCEPT, (time.perf_counter() - t0) * 1000.0)

    def _submit_request(self, payload: dict[str, Any]) -> dict[str, Any]:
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
            payload_raw: str | None = None
            with db.transaction() as conn:
                # 路由行加锁：与切流翻转互斥，保证 queue 归属与切流线性一致
                routing = conn.execute(
                    "SELECT primary_queue FROM routing WHERE id=1 FOR UPDATE"
                ).fetchone()
                current_queue = routing["primary_queue"]

                existing = conn.execute(
                    "SELECT seq, queue_name, enqueued_at, status, queue_payload "
                    "FROM request_log WHERE request_no=%s",
                    (request_no,),
                ).fetchone()

                if existing is not None:
                    # 同请求号重试：返回原流水号；已入队则绝不重复入队
                    seq = int(existing["seq"])
                    qname = existing["queue_name"]
                    duplicate = True
                    row_status = existing["status"]
                    need_enqueue = existing["enqueued_at"] is None
                    # 优先复用首请求的逐字节信封（与队列载荷一致，便于精确认领/补投）
                    payload_raw = existing["queue_payload"]
                else:
                    seq = int(conn.execute("SELECT nextval('request_seq') AS s").fetchone()["s"])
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
                    payload_raw = encode_envelope(envelope)
                    conn.execute(
                        "INSERT INTO request_log "
                        "(seq, request_no, space_id, session_id, action, amount, "
                        " queue_name, status, queue_payload) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,'queued',%s)",
                        (seq, request_no, space_id, session_id, action, amount,
                         current_queue, payload_raw),
                    )
                    qname = current_queue
                    duplicate = False
                    row_status = "queued"
                    need_enqueue = True

            # 事务已提交：投递到对应队列（仍持 submit_lock，保证入队序 == seq 序）
            if need_enqueue:
                if not payload_raw:
                    # 兜底重建（异常路径；正常路径在受理事务内已生成并落库）
                    payload_raw = encode_envelope({
                        "v": 1, "seq": seq, "request_no": request_no,
                        "space_id": space_id, "session_id": session_id,
                        "action": action, "amount": amount,
                        "ts": datetime.utcnow().isoformat() + "Z",
                    })
                try:
                    self.queues[qname].rpush(payload_raw)
                except QueueUnavailable as e:
                    # 流水已落库但未入队；客户端用同一 request_no 重试时会补投
                    log.warning("enqueue seq=%s to %s failed: %s", seq, qname, e)
                    raise ServiceError(503, "QUEUE_UNAVAILABLE",
                                       f"队列 {qname} 暂不可用，可用同一请求号重试：{e}")
                with db.transaction() as conn:
                    conn.execute(
                        "UPDATE request_log SET enqueued_at=now() WHERE seq=%s", (seq,)
                    )
                # 立即唤醒 worker 调度，降低“已入队待取”延迟
                try:
                    self.worker.kick()
                except Exception:  # noqa: BLE001
                    pass

        log.info("accepted request_no=%s seq=%s queue=%s mode=%s duplicate=%s %s/%s %s amount=%s",
                 request_no, seq, qname, getattr(self.worker, "mode", "?"),
                 duplicate, space_id, session_id, action, amount)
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
            "mode": getattr(self.worker, "mode", None),
            "scheduler_mode": getattr(self.worker, "mode", None),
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

        # 各空间待入账数 + 最老等待时长（status='queued' 行；created_at 即受理时刻）
        pending_rows = db.fetch_all(
            "SELECT space_id, COUNT(*) AS pending, "
            "COALESCE(EXTRACT(EPOCH FROM (now() - MIN(created_at))) * 1000, 0) AS oldest_wait_ms "
            "FROM request_log WHERE status='queued' GROUP BY space_id"
        )
        pending_map: dict[str, dict[str, float]] = {
            r["space_id"]: {
                "pending": int(r["pending"]),
                "oldest_wait_ms": round(float(r["oldest_wait_ms"]), 1),
            }
            for r in pending_rows
        }
        space_pending = {sp: v["pending"] for sp, v in pending_map.items()}
        space_wait_ms = {sp: v["oldest_wait_ms"] for sp, v in pending_map.items()}
        oldest_wait_ms = max((v["oldest_wait_ms"] for v in pending_map.values()), default=0.0)
        pending_total = sum(v["pending"] for v in pending_map.values())

        # 空间余额一律取实时库值（保证操作后立即查询到最新余额）；
        # 重算/差异等对账字段用后台对账快照增强（周期刷新，可用 /api/reconcile 立即刷新）。
        spaces: list[dict[str, Any]] = []
        for row in self.list_spaces():
            enr = recon_map.get(row["space_id"], {})
            pend = pending_map.get(row["space_id"], {"pending": 0, "oldest_wait_ms": 0.0})
            spaces.append({
                "space_id": row["space_id"],
                "quota_limit": int(row["quota_limit"]),
                "used": int(row["used_amount"]),
                "reserved": int(row["reserved_amount"]),
                "available": int(row["available"]),
                "active_sessions": int(row["active_sessions"]),
                "pending": int(pend["pending"]),
                "oldest_wait_ms": round(float(pend["oldest_wait_ms"]), 1),
                "calc_used": enr.get("calc_used", int(row["used_amount"])),
                "calc_reserved": enr.get("calc_reserved", int(row["reserved_amount"])),
                "replay_used": enr.get("replay_used", int(row["used_amount"])),
                "replay_reserved": enr.get("replay_reserved", int(row["reserved_amount"])),
                "session_used": enr.get("session_used", int(row["used_amount"])),
                "session_reserved": enr.get("session_reserved", int(row["reserved_amount"])),
                "diff": enr.get("diff", 0),
                "ok": enr.get("ok", True),
            })

        mode = getattr(self.worker, "mode", "original")
        mode_info = self.worker.mode_info() if hasattr(self.worker, "mode_info") else {"mode": mode}
        mode_since_epoch = getattr(self.worker, "mode_since", SERVICE_STARTED_AT)

        return {
            "ok": True,
            "server_time": datetime.utcnow().isoformat() + "Z",
            # 进程标识与运行时长（切换模式/切流均在同一进程内完成，PID 不变）
            "pid": os.getpid(),
            "service_pid": os.getpid(),
            "process_started_at": datetime.utcfromtimestamp(SERVICE_STARTED_AT).isoformat() + "Z",
            "uptime_s": round(time.time() - SERVICE_STARTED_AT, 1),
            # 当前调度模式（默认原模式；在线切换，无需重启）
            "mode": mode,
            "scheduling_mode": mode,
            "optimization_mode": mode,
            "mode_name": mode_info.get("mode_name",
                                       "加速模式" if mode == "accelerated" else "原模式"),
            "mode_label": mode_info.get("mode_label", ""),
            "accelerated": mode == "accelerated",
            "optimization_enabled": mode == "accelerated",
            "mode_since": datetime.utcfromtimestamp(mode_since_epoch).isoformat() + "Z",
            "acceleration": jsonable(mode_info),
            # 三段耗时统计（受理入队 / 队列取数 / 账本入账）
            "timing": TIMING.snapshot(),
            # 各空间待入账数与最老等待时长
            "space_pending": space_pending,
            "space_wait_ms": space_wait_ms,
            "pending_total": pending_total,
            "oldest_wait_ms": round(oldest_wait_ms, 1),
            "oldest_wait_s": round(oldest_wait_ms / 1000.0, 2),
            # 服务端混合突发任务进度
            "burst": self.bursts.latest(),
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

    # ------------------------------------------------------------- scheduling mode
    def set_scheduling_mode(self, raw: Any) -> dict[str, Any]:
        """在线切换调度模式（original/accelerated）。

        切换只改 Worker 内的运行模式标志并唤醒调度循环：原进程/PID/HTTP 与队列连接
        全部保留；加速线程池接手剩余积压（已在 inflight 的在途消息由各自任务收尾），
        退回原模式后 worker 线程回到逐笔闸门调度，在途与后续请求恢复原模式排空。
        """
        from .worker import normalize_mode
        new_mode = normalize_mode(raw)
        if new_mode is None:
            raise ServiceError(
                400, "BAD_MODE",
                "mode 必须是 original（原模式）或 accelerated（加速模式）；"
                "亦接受 原模式/加速/on/off 等写法")
        old_mode = getattr(self.worker, "mode", "original")
        changed = old_mode != new_mode
        self.worker.set_mode(new_mode)

        detail = (f"调度模式 {old_mode} -> {new_mode}（pid={os.getpid()}，"
                  f"{'引擎已切换并直接接手剩余积压' if changed else '模式未变化'}）")
        try:
            with db.transaction() as conn:
                migration._event(conn, "scheduling_mode_changed", None, None, None, detail)
        except Exception:  # noqa: BLE001
            log.exception("write scheduling mode event failed")
        log.info("scheduling mode set via API: %s -> %s changed=%s pid=%s",
                 old_mode, new_mode, changed, os.getpid())
        return {
            "ok": True,
            "mode": new_mode,
            "scheduling_mode": new_mode,
            "optimization_mode": new_mode,
            "previous_mode": old_mode,
            "changed": changed,
            "pid": os.getpid(),
            "uptime_s": round(time.time() - SERVICE_STARTED_AT, 1),
            "mode_info": self.worker.mode_info() if hasattr(self.worker, "mode_info") else {},
            "message": ("已开启加速：空间并行入账 + 热点公平，剩余积压由当前进程直接接手"
                        if new_mode == "accelerated"
                        else "已退回原模式：恢复单线程全局最小流水逐笔有序排空"),
        }

    def get_scheduling_mode(self) -> dict[str, Any]:
        mode = getattr(self.worker, "mode", "original")
        return {"ok": True, "mode": mode, "scheduling_mode": mode,
                "optimization_mode": mode, "pid": os.getpid(),
                "mode_info": self.worker.mode_info() if hasattr(self.worker, "mode_info") else {}}

    # ------------------------------------------------------------- mixed burst
    def start_mixed_burst(self, params: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(params, dict):
            raise ServiceError(400, "BAD_REQUEST", "请求体必须是 JSON 对象")
        return self.bursts.start(params)

    def get_burst(self) -> dict[str, Any]:
        return {"ok": True, "burst": self.bursts.latest()}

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
