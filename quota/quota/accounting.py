"""配额入账核心：严格按流水号顺序应用单个请求。

规则（与需求一一对应）：
- reserve（预占）：仅当空间存在、会话为新会话且 used+reserved+amount <= limit 时锁额度；
- writeoff（核销）：会话处于预占中且实占 amount <= 预占 R 时，amount 转已用，
  整笔预占 R 从 reserved 移除（其中 amount 转 used，余量 R-amount 退回到可用）；
- release（释放）：预占中会话的整笔 R 退回；
- 其余一切情况记 rejected 且额度不变。

调用方（worker）已通过 per-space 流水号闸门保证同一空间按 seq 顺序调用本函数；
本函数内部仍对 space / session / request_log 行加锁并做状态校验，保证幂等。
"""
from __future__ import annotations

import logging
from typing import Any

import psycopg

log = logging.getLogger("quota.accounting")

# 业务拒绝原因码
R_UNKNOWN_SPACE = "UNKNOWN_SPACE"
R_SESSION_EXISTS = "SESSION_ALREADY_RESERVED"
R_QUOTA_EXCEEDED = "QUOTA_EXCEEDED"
R_BAD_AMOUNT = "BAD_AMOUNT"
R_SESSION_NOT_RESERVED = "SESSION_NOT_RESERVED"
R_WRITEOFF_EXCEEDS = "WRITEOFF_EXCEEDS_RESERVATION"
R_UNKNOWN_ACTION = "UNKNOWN_ACTION"


def _now_expr() -> str:
    return "now()"


def apply_envelope(conn: psycopg.Connection, env: dict[str, Any]) -> dict[str, Any]:
    """在调用方事务内对一条消息入账。返回处理结果描述。"""
    seq = int(env["seq"])
    request_no = env["request_no"]
    space_id = env["space_id"]
    session_id = env["session_id"]
    action = env["action"]
    amount = int(env.get("amount") or 0)

    # 1) 流水行加锁；重复投递（at-least-once）时直接跳过
    row = conn.execute(
        "SELECT seq, status FROM request_log WHERE seq=%s FOR UPDATE", (seq,)
    ).fetchone()
    if row is None:
        # 消息引用了不存在的流水（不应发生）；抛出让上层重试/死信
        raise RuntimeError(f"request_log seq={seq} missing for envelope {request_no}")
    if row["status"] != "queued":
        return {"seq": seq, "skipped": True, "status": row["status"]}

    # 2) 空间行加锁（串行化同一空间的余额变更）
    space = conn.execute(
        "SELECT space_id, quota_limit, used_amount, reserved_amount "
        "FROM space_quota WHERE space_id=%s FOR UPDATE",
        (space_id,),
    ).fetchone()

    def reject(reason: str, detail: dict[str, Any]) -> dict[str, Any]:
        detail = {"reason": reason, **detail}
        conn.execute(
            "UPDATE request_log SET status='rejected', reason=%s, result_json=%s, "
            "processed_at=now(), attempts=attempts + 1 WHERE seq=%s",
            (reason, psycopg.types.json.Json(detail), seq),
        )
        log.info("seq=%s %s/%s %s REJECTED %s %s", seq, space_id, session_id, action, reason, detail)
        return {"seq": seq, "decision": "rejected", "reason": reason, "detail": detail}

    if space is None:
        return reject(R_UNKNOWN_SPACE, {"space_id": space_id})

    limit = int(space["quota_limit"])
    used = int(space["used_amount"])
    reserved = int(space["reserved_amount"])
    available = limit - used - reserved

    # 3) 动作分发
    if action == "reserve":
        if amount <= 0:
            return reject(R_BAD_AMOUNT, {"amount": amount})
        sess = conn.execute(
            "SELECT session_id, status FROM sessions WHERE session_id=%s FOR UPDATE",
            (session_id,),
        ).fetchone()
        if sess is not None:
            return reject(
                R_SESSION_EXISTS,
                {"session_id": session_id, "session_status": sess["status"]},
            )
        if amount > available:
            return reject(
                R_QUOTA_EXCEEDED,
                {
                    "limit": limit,
                    "used": used,
                    "reserved": reserved,
                    "available": available,
                    "need": amount,
                },
            )
        # 锁额度：reserved += R，新建预占会话
        conn.execute(
            "UPDATE space_quota SET reserved_amount = reserved_amount + %s "
            "WHERE space_id=%s",
            (amount, space_id),
        )
        conn.execute(
            "INSERT INTO sessions (session_id, space_id, status, reserved_amount, used_amount, "
            "remaining_amount, reserve_seq) VALUES (%s,%s,'reserved',%s,0,%s,%s)",
            (session_id, space_id, amount, amount, seq),
        )
        result = {
            "decision": "accepted",
            "action": "reserve",
            "reserved": amount,
            "limit": limit,
            "used": used,
            "reserved_after": reserved + amount,
            "available_after": available - amount,
        }
        conn.execute(
            "UPDATE request_log SET status='accepted', reason=NULL, result_json=%s, "
            "lock_amount=%s, processed_at=now(), attempts=attempts + 1 WHERE seq=%s",
            (psycopg.types.json.Json(result), amount, seq),
        )
        log.info("seq=%s reserve %s/%s R=%s OK (available %s->%s)",
                 seq, space_id, session_id, amount, available, available - amount)
        return {"seq": seq, "decision": "accepted", "result": result}

    if action in ("writeoff", "release"):
        sess = conn.execute(
            "SELECT session_id, status, reserved_amount, used_amount, remaining_amount "
            "FROM sessions WHERE session_id=%s FOR UPDATE",
            (session_id,),
        ).fetchone()
        if sess is None or sess["status"] != "reserved":
            return reject(
                R_SESSION_NOT_RESERVED,
                {
                    "session_id": session_id,
                    "session_status": None if sess is None else sess["status"],
                    "action": action,
                },
            )
        r_total = int(sess["reserved_amount"])
        remaining = int(sess["remaining_amount"])

        if action == "writeoff":
            actual = amount
            if actual < 0 or actual > remaining:
                return reject(
                    R_WRITEOFF_EXCEEDS,
                    {"reserved": r_total, "remaining": remaining, "actual": actual},
                )
            # 核销：actual 转已用；整笔预占 R 出 reserved（actual 入 used，余量退回）
            conn.execute(
                "UPDATE space_quota SET used_amount = used_amount + %s, "
                "reserved_amount = reserved_amount - %s WHERE space_id=%s",
                (actual, r_total, space_id),
            )
            conn.execute(
                "UPDATE sessions SET status='written_off', used_amount=%s, remaining_amount=0, "
                "settle_seq=%s, closed_at=now() WHERE session_id=%s",
                (actual, seq, session_id),
            )
            result = {
                "decision": "accepted",
                "action": "writeoff",
                "reserved": r_total,
                "actual": actual,
                "refunded": r_total - actual,
                "limit": limit,
                "used_after": used + actual,
                "reserved_after": reserved - r_total,
            }
            conn.execute(
                "UPDATE request_log SET status='accepted', reason=NULL, result_json=%s, "
                "lock_amount=%s, processed_at=now(), attempts=attempts + 1 WHERE seq=%s",
                (psycopg.types.json.Json(result), r_total, seq),
            )
            log.info("seq=%s writeoff %s/%s actual=%s R=%s refund=%s OK",
                     seq, space_id, session_id, actual, r_total, r_total - actual)
            return {"seq": seq, "decision": "accepted", "result": result}

        # release：整笔预占退回
        conn.execute(
            "UPDATE space_quota SET reserved_amount = reserved_amount - %s WHERE space_id=%s",
            (r_total, space_id),
        )
        conn.execute(
            "UPDATE sessions SET status='released', remaining_amount=0, "
            "settle_seq=%s, closed_at=now() WHERE session_id=%s",
            (seq, session_id),
        )
        result = {
            "decision": "accepted",
            "action": "release",
            "released": r_total,
            "limit": limit,
            "reserved_after": reserved - r_total,
            "available_after": available + r_total,
        }
        conn.execute(
            "UPDATE request_log SET status='accepted', reason=NULL, result_json=%s, "
            "lock_amount=%s, processed_at=now(), attempts=attempts + 1 WHERE seq=%s",
            (psycopg.types.json.Json(result), r_total, seq),
        )
        log.info("seq=%s release %s/%s R=%s OK", seq, space_id, session_id, r_total)
        return {"seq": seq, "decision": "accepted", "result": result}

    return reject(R_UNKNOWN_ACTION, {"action": action})
