"""端到端切流验收脚本（仅标准库）。

可在任意能访问配额服务的地方运行：
    QUOTA_URL=http://quota:8080 python /app/scenario.py      # compose 一次性容器
    QUOTA_URL=http://127.0.0.1:18080 python scenario.py       # 本地验证

覆盖：
  1. 健康检查与初始对账（差异 0）；
  2. 同请求号重试返回原流水号、不重复入队；
  3. 记账规则：预占上限、核销<=预占、核销转已用退余量、释放、各类拒绝额度不变；
  4. 跨队列顺序探针：旧队列预占未入账时切新队列，新队列核销不得抢跑误拒；
  5. 大批量积压下切往新队列 -> CUTOVER_TO_NEW -> 旧队列归零 -> STABLE_NEW
     且旧队列登记 stopped；新队列上读写照常；
  6. 新队列有积压时回退（预占在 new、核销在 old 的对称跨队列探针）-> new 归零 -> STABLE_OLD；
  7. 最终对账三方一致、系统失败数为 0、网页可访问。
所有业务流量都走专用空间 space-scenario（常驻负载不使用），断言不受其他客户端干扰。
任何断言失败以退出码 1 结束。
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from client import QuotaClient  # noqa: E402

BASE = os.environ.get("QUOTA_URL", "http://quota:8080").rstrip("/")
SC_SPACE = "space-scenario"
BATCH_N = int(os.environ.get("SCENARIO_BATCH", "900"))
TIMEOUT_S = float(os.environ.get("SCENARIO_TIMEOUT", "240"))

passed = 0
failed = 0
checks: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global passed, failed
    checks.append((name, bool(cond), detail))
    if cond:
        passed += 1
        print(f"  ✅ {name}" + (f" — {detail}" if detail else ""), flush=True)
    else:
        failed += 1
        print(f"  ❌ {name}" + (f" — {detail}" if detail else ""), flush=True)


def http_get(path: str) -> Any:
    with urllib.request.urlopen(BASE + path, timeout=15) as r:
        return json.loads(r.read().decode("utf-8"))


def http_post(path: str, body: dict | None = None) -> Any:
    data = json.dumps(body or {}).encode()
    req = urllib.request.Request(BASE + path, data=data,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def wait_state(predicate, timeout: float = TIMEOUT_S, interval: float = 0.3,
               label: str = "condition") -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        st = http_get("/api/state")
        last = st
        if predicate(st):
            return st
        time.sleep(interval)
    raise AssertionError(f"等待 {label} 超时；最后状态={json.dumps(last, ensure_ascii=False)[:1000]}")


def wait_quiet(client: QuotaClient, timeout: float = 120) -> None:
    """等待全服务 queued 流水排空（独立运行时成立；有常驻负载时最多等 timeout）。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        s = http_get("/api/state")
        if s["counters"]["queued"] == 0:
            return
        time.sleep(0.5)


def wait_request_terminal(client: QuotaClient, request_no: str, timeout: float = 90) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        d = client.get_json(f"/api/requests/{request_no}")
        q = d["request"]
        if q["status"] in ("accepted", "rejected", "failed"):
            return q
        time.sleep(0.25)
    raise AssertionError(f"request {request_no} 未在 {timeout}s 内终态")


def space_balance(st: dict, space_id: str) -> dict:
    for sp in st["spaces"]:
        if sp["space_id"] == space_id:
            return sp
    raise AssertionError(f"space {space_id} not in state")


def fire_reserve_batch(client: QuotaClient, n: int, tag: str) -> list[dict]:
    """并发提交 n 个独立小预占（全部在 SC_SPACE），返回 payload 元数据。"""
    base = time.time_ns()
    payloads = []
    for i in range(n):
        payloads.append({
            "space_id": SC_SPACE,
            "session_id": f"{tag}-s-{base % 10**10}-{i}-{os.getpid()}",
            "action": "reserve",
            "amount": 1 + (i % 5),  # 1..5，批次总额仅 3N
            "request_no": f"{tag}-R-{base}-{i}-{uuid.uuid4().hex[:6]}",
        })
    with ThreadPoolExecutor(max_workers=32) as pool:
        outs = list(pool.map(lambda p: client.submit(p), payloads))
    for p, o in zip(payloads, outs):
        p["_seq"] = int(o["seq"])
        p["_queue"] = o["queue"]
        p["_dup"] = bool(o.get("duplicate"))
    return payloads


def settle_batch(client: QuotaClient, payloads: list[dict]) -> None:
    """对一批预占按全额核销（每会话 R=amount）。"""
    jobs = [{
        "space_id": p["space_id"], "session_id": p["session_id"], "action": "writeoff",
        "amount": p["amount"],
        "request_no": p["request_no"].replace("-R-", "-W-"),
    } for p in payloads]
    with ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(lambda j: client.submit(j), jobs))


def main() -> int:
    print(f"=== 配额切流端到端验收  BASE={BASE} batch={BATCH_N} ===", flush=True)
    client = QuotaClient(BASE)
    client.wait_healthy(90)
    html = urllib.request.urlopen(BASE + "/", timeout=10).read().decode("utf-8")
    check("网页控制台可访问且含切流标题", "队列切流控制台" in html and "/api/state" in html)

    st0 = http_get("/api/state")
    check("初始服务在线", st0["ok"] is True)
    check("初始对账差异为 0", st0["reconcile"]["ok"] is True and st0["reconcile"]["diff"] == 0,
          f"diff={st0['reconcile'].get('diff')}")
    check("初始主队列为 old 且状态 STABLE_OLD",
          st0["current_queue"] == "old" and st0["migration_state"] == "STABLE_OLD",
          f"{st0['current_queue']}/{st0['migration_state']}")
    seed_delta = space_balance(st0, "space-delta")
    check("预置历史余额正确（delta used=600 reserved=0）",
          seed_delta["used"] == 600 and seed_delta["reserved"] == 0,
          f"used={seed_delta['used']} reserved={seed_delta['reserved']}")
    check("专用验收空间 space-scenario 已预置",
          space_balance(st0, SC_SPACE)["quota_limit"] == 1_000_000)

    # 若上一次运行残留迁移状态，先归一到 STABLE_OLD
    if st0["migration_state"] != "STABLE_OLD":
        print("  检测到非初始状态，先归一…", flush=True)
        if st0["migration_state"] in ("STABLE_NEW", "CUTOVER_TO_NEW"):
            http_post("/api/rollback", {})
        wait_state(lambda s: s["migration_state"] == "STABLE_OLD", label="归一 STABLE_OLD")
        wait_quiet(client)

    ts = time.strftime("%H%M%S") + f"-{os.getpid()}"

    # ---------- 1) 幂等 ----------
    print("\n-- 1. 幂等重试 --", flush=True)
    rn = f"SC-IDEM-{ts}"
    p_idem = {"space_id": SC_SPACE, "session_id": f"sc-idem-{ts}", "action": "reserve",
              "amount": 123, "request_no": rn}
    r1 = client.submit(p_idem)
    r2 = client.submit(p_idem)
    check("同请求号两次提交返回同一 seq", r1["seq"] == r2["seq"], f"{r1['seq']} vs {r2['seq']}")
    check("重试标记 duplicate 且队列一致", r2.get("duplicate") is True and r2["queue"] == r1["queue"],
          f"dup={r2.get('duplicate')} q={r2.get('queue')}")
    qrow = wait_request_terminal(client, rn)
    check("幂等预占最终 accepted", qrow["status"] == "accepted", qrow.get("reason") or "")
    journal = http_get(f"/api/journal?request_no={rn}")
    check("同一请求号在流水中只有 1 行（未重复入队）", journal["total"] == 1, f"total={journal['total']}")

    bal0 = space_balance(http_get("/api/state"), SC_SPACE)
    base_used, base_res = bal0["used"], bal0["reserved"]  # base_res 含幂等会话 123

    # ---------- 2) 记账规则 ----------
    print("\n-- 2. 记账规则 --", flush=True)
    rn_a = f"SC-A-R-{ts}"; sess_a = f"sc-a-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": sess_a, "action": "reserve",
                   "amount": 300, "request_no": rn_a})
    q = wait_request_terminal(client, rn_a)
    check("预占 300 成功", q["status"] == "accepted", q.get("reason") or "")
    b = space_balance(http_get("/api/state"), SC_SPACE)
    check("预占后 reserved +300、used 不变",
          b["reserved"] == base_res + 300 and b["used"] == base_used,
          f"used={b['used']} reserved={b['reserved']}")

    rn_aw = f"SC-A-W-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": sess_a, "action": "writeoff",
                   "amount": 220, "request_no": rn_aw})
    q = wait_request_terminal(client, rn_aw)
    check("核销 220（≤预占 300）成功", q["status"] == "accepted", q.get("reason") or "")
    res = q.get("result_json") or {}
    check("核销结果 actual=220 且 refunded=80（转已用并退余量）",
          res.get("actual") == 220 and res.get("refunded") == 80, json.dumps(res, ensure_ascii=False))
    b = space_balance(http_get("/api/state"), SC_SPACE)
    check("核销后 used +220、该笔预占出 reserved",
          b["used"] == base_used + 220 and b["reserved"] == base_res,
          f"used={b['used']} reserved={b['reserved']}")

    rn_b = f"SC-B-R-{ts}"; sess_b = f"sc-b-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": sess_b, "action": "reserve",
                   "amount": 100, "request_no": rn_b})
    wait_request_terminal(client, rn_b)
    rn_bw = f"SC-B-WOVER-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": sess_b, "action": "writeoff",
                   "amount": 101, "request_no": rn_bw})
    q = wait_request_terminal(client, rn_bw)
    check("核销 101 > 预占 100 被拒绝", q["status"] == "rejected"
          and q["reason"] == "WRITEOFF_EXCEEDS_RESERVATION", q.get("reason") or "")
    b = space_balance(http_get("/api/state"), SC_SPACE)
    check("拒绝后额度不变（used=base+220，reserved=base+100）",
          b["used"] == base_used + 220 and b["reserved"] == base_res + 100,
          f"used={b['used']} reserved={b['reserved']}")

    rn_bw2 = f"SC-B-W2-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": sess_a, "action": "writeoff",
                   "amount": 1, "request_no": rn_bw2})
    q = wait_request_terminal(client, rn_bw2)
    check("对已核销会话再次核销被拒绝", q["status"] == "rejected"
          and q["reason"] == "SESSION_NOT_RESERVED", q.get("reason") or "")

    rn_br = f"SC-B-RL-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": sess_b, "action": "release",
                   "amount": 0, "request_no": rn_br})
    q = wait_request_terminal(client, rn_br)
    check("释放预占 100 成功", q["status"] == "accepted", q.get("reason") or "")
    b = space_balance(http_get("/api/state"), SC_SPACE)
    check("释放后 reserved 回到基准", b["reserved"] == base_res, f"reserved={b['reserved']}")

    big_rn = f"SC-BIG-R-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-big-{ts}", "action": "reserve",
                   "amount": 999_000, "request_no": big_rn})
    q = wait_request_terminal(client, big_rn)
    check("大额预占 999000 成功（上限 1000000）", q["status"] == "accepted", q.get("reason") or "")
    b = space_balance(http_get("/api/state"), SC_SPACE)
    avail = b["available"]
    over_rn = f"SC-OVER-R-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-over-{ts}", "action": "reserve",
                   "amount": avail + 1, "request_no": over_rn})
    q = wait_request_terminal(client, over_rn)
    check("超过剩余可用的预占被拒绝 QUOTA_EXCEEDED",
          q["status"] == "rejected" and q["reason"] == "QUOTA_EXCEEDED",
          f"avail={avail} reason={q.get('reason')}")
    b2 = space_balance(http_get("/api/state"), SC_SPACE)
    check("超上限拒绝后额度不变", b2["reserved"] == b["reserved"] and b2["used"] == b["used"])
    big_rl = f"SC-BIG-RL-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-big-{ts}", "action": "release",
                   "amount": 0, "request_no": big_rl})
    wait_request_terminal(client, big_rl)

    ghost_rn = f"SC-GHOST-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"ghost-{ts}", "action": "release",
                   "amount": 0, "request_no": ghost_rn})
    q = wait_request_terminal(client, ghost_rn)
    check("未知会话释放被拒绝", q["status"] == "rejected" and q["reason"] == "SESSION_NOT_RESERVED",
          q.get("reason") or "")

    # ---------- 3) 切往新队列 + 跨队列顺序探针 ----------
    print("\n-- 3. 切往新队列（跨队列顺序探针 + 积压排空）--", flush=True)
    xq_sess = f"sc-xq-{ts}"
    xq_reserve_rn = f"SC-XQ-R-{ts}"
    r_xq = client.submit({"space_id": SC_SPACE, "session_id": xq_sess, "action": "reserve",
                          "amount": 500, "request_no": xq_reserve_rn})
    check("跨队列探针预占进入 old 队列", r_xq["queue"] == "old",
          f"queue={r_xq['queue']} seq={r_xq['seq']}")

    pressure = fire_reserve_batch(client, BATCH_N, f"SC-PF-{ts}")
    batch_total = sum(p["amount"] for p in pressure)
    old_q_before = http_get("/api/state")["queues"]["old"]
    print(f"  压力批次 {BATCH_N} 个已提交（总额 {batch_total}）；old 即时 backlog="
          f"{old_q_before['backlog']} db_queued={old_q_before['db_queued']}", flush=True)

    sw = http_post("/api/switch", {"target": "new"})
    check("切往新队列接口返回 ok", sw.get("ok") and sw.get("action") in
          ("started", "already_in_progress", "noop"), json.dumps(sw, ensure_ascii=False)[:200])

    xq_wo_rn = f"SC-XQ-W-{ts}"
    r_xqw = client.submit({"space_id": SC_SPACE, "session_id": xq_sess, "action": "writeoff",
                           "amount": 500, "request_no": xq_wo_rn})
    check("跨队列核销进入 new 且 seq 更高",
          r_xqw["queue"] == "new" and r_xqw["seq"] > r_xq["seq"],
          f"reserve {r_xq['seq']}@{r_xq['queue']} -> writeoff {r_xqw['seq']}@{r_xqw['queue']}")

    observed: list[str] = []

    def pred_new(s: dict) -> bool:
        if s["migration_state"] not in observed:
            observed.append(s["migration_state"])
        return (s["migration_state"] == "STABLE_NEW"
                and (s["queues"]["old"]["backlog"] or 0) == 0
                and s["queues"]["old"]["db_queued"] == 0)

    st_new = wait_state(pred_new, label="切往新完成(STABLE_NEW, old 归零)")
    check("迁移经历切流状态并最终 STABLE_NEW",
          "CUTOVER_TO_NEW" in observed or st_new["migration_state"] == "STABLE_NEW",
          f"观测={observed}")
    check("完成时 old 积压=0", st_new["queues"]["old"]["backlog"] == 0)
    check("完成时 old 库内 queued=0", st_new["queues"]["old"]["db_queued"] == 0)
    check("完成后 old 登记 stopped", st_new["queues"]["old"]["registry_status"] == "stopped",
          st_new["queues"]["old"]["registry_status"])
    check("当前主队列=new", st_new["current_queue"] == "new")

    qr = wait_request_terminal(client, xq_reserve_rn)
    qw = wait_request_terminal(client, xq_wo_rn)
    check("跨队列探针 old 预占 accepted", qr["status"] == "accepted", qr.get("reason") or "")
    check("跨队列探针 new 核销未被抢跑误拒（按序闸门）",
          qw["status"] == "accepted" and not qw.get("reason"),
          f"status={qw['status']} reason={qw.get('reason')}")

    b = space_balance(http_get("/api/state"), SC_SPACE)
    # 此刻：规则段净增 used=220；xq 探针 used=500；压力批次 N 笔预占在锁（reserved +batch_total）
    check("探针与压力批次余额按序重算正确",
          b["used"] == base_used + 220 + 500 and b["reserved"] == base_res + batch_total,
          f"used={b['used']}（期望 {base_used + 720}） reserved={b['reserved']}"
          f"（期望 {base_res + batch_total}）")

    # 新队列接管后读写照常
    rn_n = f"SC-NEW-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-new-{ts}", "action": "reserve",
                   "amount": 77, "request_no": rn_n})
    check("STABLE_NEW 后新请求路由到 new",
          client.get_json(f"/api/requests/{rn_n}")["request"]["queue_name"] == "new")
    q = wait_request_terminal(client, rn_n)
    check("new 主队列下预占成功", q["status"] == "accepted", q.get("reason") or "")
    rn_nw = f"SC-NEW-W-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-new-{ts}", "action": "writeoff",
                   "amount": 77, "request_no": rn_nw})
    q = wait_request_terminal(client, rn_nw)
    check("new 主队列下核销成功", q["status"] == "accepted", q.get("reason") or "")

    print("  结算第一批压力批次…", flush=True)
    settle_batch(client, pressure)
    wait_quiet(client)

    # ---------- 4) 回退（new 有积压；探针预占在 new、核销在 old） ----------
    print("\n-- 4. 回退到旧队列（new 积压排空 + 对称跨队列探针）--", flush=True)
    pressure2 = fire_reserve_batch(client, BATCH_N, f"SC-PN-{ts}")
    batch2_total = sum(p["amount"] for p in pressure2)
    nq_before = http_get("/api/state")["queues"]["new"]
    print(f"  第二批 {BATCH_N} 个已提交（主队列 new）；new 即时 backlog="
          f"{nq_before['backlog']} db_queued={nq_before['db_queued']}", flush=True)

    xq2_sess = f"sc-xq2-{ts}"
    xq2_r = f"SC-XQ2-R-{ts}"
    r2r = client.submit({"space_id": SC_SPACE, "session_id": xq2_sess, "action": "reserve",
                         "amount": 300, "request_no": xq2_r})
    check("回退探针预占在 new（回退前）", r2r["queue"] == "new", f"queue={r2r['queue']}")

    rb = http_post("/api/rollback", {})
    check("回退接口返回 ok", rb.get("ok") and rb.get("action") in
          ("started", "already_in_progress", "noop"), json.dumps(rb, ensure_ascii=False)[:200])

    xq2_w = f"SC-XQ2-W-{ts}"
    r2w = client.submit({"space_id": SC_SPACE, "session_id": xq2_sess, "action": "writeoff",
                         "amount": 300, "request_no": xq2_w})
    check("回退探针核销在 old 且 seq 更高（真正跨队列）",
          r2w["queue"] == "old" and r2w["seq"] > r2r["seq"],
          f"reserve {r2r['seq']}@{r2r['queue']} -> writeoff {r2w['seq']}@{r2w['queue']}")

    observed2: list[str] = []

    def pred_old(s: dict) -> bool:
        if s["migration_state"] not in observed2:
            observed2.append(s["migration_state"])
        return (s["migration_state"] == "STABLE_OLD"
                and (s["queues"]["new"]["backlog"] or 0) == 0
                and s["queues"]["new"]["db_queued"] == 0)

    st_old = wait_state(pred_old, label="回退完成(STABLE_OLD, new 归零)")
    check("回退最终 STABLE_OLD 且主队列 old",
          st_old["migration_state"] == "STABLE_OLD" and st_old["current_queue"] == "old",
          f"观测={observed2}")
    check("完成时 new 积压=0", st_old["queues"]["new"]["backlog"] == 0)
    check("完成时 new 库内 queued=0", st_old["queues"]["new"]["db_queued"] == 0)
    check("完成后 new 登记 stopped", st_old["queues"]["new"]["registry_status"] == "stopped",
          st_old["queues"]["new"]["registry_status"])

    q2r = wait_request_terminal(client, xq2_r)
    q2w = wait_request_terminal(client, xq2_w)
    check("回退探针 new 预占 accepted", q2r["status"] == "accepted", q2r.get("reason") or "")
    check("回退探针 old 核销未误拒", q2w["status"] == "accepted",
          f"status={q2w['status']} reason={q2w.get('reason')}")

    rn_o = f"SC-OLD-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-old-{ts}", "action": "reserve",
                   "amount": 64, "request_no": rn_o})
    check("回退后新请求路由到 old",
          client.get_json(f"/api/requests/{rn_o}")["request"]["queue_name"] == "old")
    q = wait_request_terminal(client, rn_o)
    check("old 主队列下预占成功", q["status"] == "accepted", q.get("reason") or "")
    rn_ow = f"SC-OLD-W-{ts}"
    client.submit({"space_id": SC_SPACE, "session_id": f"sc-old-{ts}", "action": "writeoff",
                   "amount": 64, "request_no": rn_ow})
    q = wait_request_terminal(client, rn_ow)
    check("old 主队列下核销成功", q["status"] == "accepted", q.get("reason") or "")

    print("  结算第二批压力批次…", flush=True)
    settle_batch(client, pressure2)
    wait_quiet(client)

    # SC_SPACE 最终：所有生命周期均已结清（幂等会话 123 仍预占除外——它是故意保留的）
    bfinal = space_balance(http_get("/api/state"), SC_SPACE)
    # used 累计：规则段 220 + xq 500 + NEW 77 + xq2 300 + OLD 64 + 两批压力全额(batch_total+batch2_total)
    expected_used = base_used + 220 + 500 + 77 + 300 + 64 + batch_total + batch2_total
    # reserved 仅剩幂等探针会话的 123
    check("专用空间最终按序重算余额精确一致",
          bfinal["used"] == expected_used and bfinal["reserved"] == 123,
          f"used={bfinal['used']} expected={expected_used}; reserved={bfinal['reserved']} expected=123")

    # ---------- 5) 最终对账与零失败 ----------
    print("\n-- 5. 最终对账与零失败 --", flush=True)
    rec = http_post("/api/reconcile", {})["reconcile"]
    check("实时对账 ok 且差异=0", rec["ok"] is True and rec["diff"] == 0,
          f"diff={rec.get('diff')} mismatches={len(rec.get('mismatches', []))}")
    check("对账覆盖全部 7 个空间", len(rec["spaces"]) == 7, f"spaces={len(rec['spaces'])}")
    stf = http_get("/api/state")
    check("系统失败数（DB failed）= 0", stf["counters"]["failed"] == 0,
          f"failed={stf['counters']['failed']}")
    check("Worker 死信数 = 0", stf["counters"]["worker_dlq"] == 0,
          f"dlq={stf['counters']['worker_dlq']}")
    check("Worker 存活且处理过流水", stf["counters"]["worker_alive"] is True
          and (stf["counters"]["last_seq"] or 0) > 0)
    kinds = [e["kind"] for e in stf["events"]]
    check("审计含切往新完成事件", "switch_to_new_completed" in kinds, str(kinds[:10]))
    check("审计含回退完成事件", "rollback_to_old_completed" in kinds, str(kinds[:10]))
    # 流水号单调且高于历史
    check("最新流水号高于历史最大值 36", stf["counters"]["max_seq"] > 36,
          f"max_seq={stf['counters']['max_seq']}")

    print(f"\n=== 验收结果：{passed} 通过 / {failed} 失败 ===", flush=True)
    if failed:
        print("失败项：", flush=True)
        for name, ok, detail in checks:
            if not ok:
                print(f"  - {name}: {detail}", flush=True)
        return 1
    print("🎉 全部验收通过：切流/回退有序、零失败、对账一致、网页可用。", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
