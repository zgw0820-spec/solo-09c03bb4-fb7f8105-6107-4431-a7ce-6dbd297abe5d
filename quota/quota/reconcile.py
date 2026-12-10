"""对账：用两种方式独立重算各空间 已用/预占，并与库内计数器、会话表三方核对。

1) 聚合公式（与入账代码同一语义）：
   used_calc     = SUM(accepted writeoff.amount)
   reserved_calc = SUM(accepted reserve.amount) - SUM(accepted writeoff/release.lock_amount)
2) 按 seq 顺序重放全部 accepted 流水，驱动会话状态机重算余额；
3) 与会话表聚合（reserved 会话 remaining 之和 / written_off 会话 used 之和）核对。
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any

from . import db

log = logging.getLogger("quota.reconcile")

_snapshot_lock = threading.Lock()
_snapshot: dict[str, Any] = {"ok": None, "checked_at": None, "spaces": [], "diff": None}


def compute_reconciliation() -> dict[str, Any]:
    started = time.time()
    conn = db.get_conn()

    # 整个对账在一个 REPEATABLE READ 快照内完成：聚合语句与顺序重放语句
    # 必须看到同一时点的数据，避免高并发入账期间跨快照比较产生虚假差异。
    conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    try:
        # ---- 方式一：聚合公式 ----
        rows = conn.execute(
            """
            SELECT s.space_id,
                   s.quota_limit,
                   s.used_amount   AS stored_used,
                   s.reserved_amount AS stored_reserved,
                   COALESCE((SELECT SUM(r.amount) FROM request_log r
                              WHERE r.space_id = s.space_id AND r.action = 'writeoff'
                                AND r.status = 'accepted'), 0) AS calc_used,
                   COALESCE((SELECT SUM(r.amount) FROM request_log r
                              WHERE r.space_id = s.space_id AND r.action = 'reserve'
                                AND r.status = 'accepted'), 0)
                   - COALESCE((SELECT SUM(r.lock_amount) FROM request_log r
                              WHERE r.space_id = s.space_id
                                AND r.action IN ('writeoff','release') AND r.status = 'accepted'), 0)
                       AS calc_reserved,
                   (SELECT COUNT(*) FROM sessions sess WHERE sess.space_id = s.space_id
                      AND sess.status = 'reserved') AS active_sessions,
                   COALESCE((SELECT SUM(sess.remaining_amount) FROM sessions sess
                              WHERE sess.space_id = s.space_id AND sess.status = 'reserved'), 0)
                       AS session_reserved,
                   COALESCE((SELECT SUM(sess.used_amount) FROM sessions sess
                              WHERE sess.space_id = s.space_id AND sess.status = 'written_off'), 0)
                       AS session_used
            FROM space_quota s
            ORDER BY s.space_id
            """
        ).fetchall()

        # ---- 方式二：按流水号顺序重放状态机 ----
        events = conn.execute(
            """
            SELECT seq, space_id, session_id, action, amount, lock_amount, status
            FROM request_log WHERE status = 'accepted' ORDER BY seq
            """
        ).fetchall()
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:  # noqa: BLE001
            db.reset_conn()
        raise
    replay_bal: dict[str, dict[str, int]] = {}
    replay_sess: dict[str, dict[str, dict[str, int | str]]] = {}
    for ev in events:
        sp = ev["space_id"]
        bal = replay_bal.setdefault(sp, {"used": 0, "reserved": 0})
        sess_map = replay_sess.setdefault(sp, {})
        sid = ev["session_id"]
        if ev["action"] == "reserve":
            bal["reserved"] += int(ev["amount"])
            sess_map[sid] = {"status": "reserved", "R": int(ev["amount"]), "used": 0}
        elif ev["action"] == "writeoff":
            s = sess_map.get(sid)
            r = int(ev["lock_amount"] or (s or {}).get("R", 0))
            bal["used"] += int(ev["amount"])
            bal["reserved"] -= r
            if s is not None:
                s["status"] = "written_off"
                s["used"] = int(ev["amount"])
        elif ev["action"] == "release":
            s = sess_map.get(sid)
            r = int(ev["lock_amount"] or (s or {}).get("R", 0))
            bal["reserved"] -= r
            if s is not None:
                s["status"] = "released"

    spaces: list[dict[str, Any]] = []
    total_diff = 0
    mismatches: list[dict[str, Any]] = []
    for r in rows:
        stored_used = int(r["stored_used"])
        stored_reserved = int(r["stored_reserved"])
        calc_used = int(r["calc_used"])
        calc_reserved = int(r["calc_reserved"])
        rep = replay_bal.get(r["space_id"], {"used": 0, "reserved": 0})
        rep_used, rep_reserved = int(rep["used"]), int(rep["reserved"])
        sess_reserved = int(r["session_reserved"])
        sess_used = int(r["session_used"])

        diff = (
            abs(stored_used - calc_used)
            + abs(stored_reserved - calc_reserved)
            + abs(stored_used - rep_used)
            + abs(stored_reserved - rep_reserved)
            + abs(stored_reserved - sess_reserved)
            + abs(stored_used - sess_used)
        )
        total_diff += diff
        ok_space = diff == 0 and stored_used + stored_reserved <= int(r["quota_limit"])
        item = {
            "space_id": r["space_id"],
            "quota_limit": int(r["quota_limit"]),
            "used": stored_used,
            "reserved": stored_reserved,
            "available": int(r["quota_limit"]) - stored_used - stored_reserved,
            "active_sessions": int(r["active_sessions"]),
            "calc_used": calc_used,
            "calc_reserved": calc_reserved,
            "replay_used": rep_used,
            "replay_reserved": rep_reserved,
            "session_used": sess_used,
            "session_reserved": sess_reserved,
            "diff": diff,
            "ok": ok_space,
        }
        spaces.append(item)
        if not ok_space:
            mismatches.append(item)

    # 流水号顺序健全性：同一空间内 accepted 事件 seq 应随入账顺序（信息性检查）
    result = {
        "ok": total_diff == 0 and not mismatches,
        "diff": total_diff,
        "mismatches": mismatches,
        "spaces": spaces,
        "replayed_events": len(events),
        "checked_at": time.time(),
        "elapsed_ms": round((time.time() - started) * 1000, 2),
    }
    with _snapshot_lock:
        _snapshot.update(result)
    if not result["ok"]:
        log.error("RECONCILE MISMATCH diff=%s mismatches=%s", total_diff, mismatches)
    else:
        log.info("reconcile ok: %s spaces, %s events, diff=0 (%.1fms)",
                 len(spaces), len(events), result["elapsed_ms"])
    return result


def get_snapshot() -> dict[str, Any]:
    with _snapshot_lock:
        return dict(_snapshot)


def reconciler_loop(stop_event: threading.Event, interval: float) -> None:
    # 启动后先跑一次
    while not stop_event.is_set():
        try:
            compute_reconciliation()
        except Exception as e:  # noqa: BLE001
            log.exception("reconcile failed: %s", e)
        stop_event.wait(interval)
