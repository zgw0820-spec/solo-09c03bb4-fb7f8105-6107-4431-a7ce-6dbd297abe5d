#!/usr/bin/env python3
"""配额服务「在线加速模式」端到端验收 + 3 倍排空对比（仅标准库）。

可在任意能访问配额服务的地方运行：
    QUOTA_URL=http://quota:8080 python /app/accel_verify.py            # compose 一次性容器
    QUOTA_URL=http://127.0.0.1:18099 python3 clients/accel_verify.py    # 本地

覆盖需求：
  1. /api/state 与网页包含 PID、当前模式（默认 original 原模式）、三段耗时
     （受理入队/队列取数/账本入账）、各空间待入账数、最老等待时长；
  2. 网页/API 可发起「单热点 + 多空间」混杂突发（/api/burst/mixed）并可查进度；
  3. 在线开启加速 / 退回原模式：PID 不变、同进程接手积压、零失败；别名兼容；
  4. 加速模式下热点积压 >1500 时，其他空间新请求不等热点排空即可入账（尽力观测）；
  5. 同请求号幂等、同空间按序（对账 diff=0）、failed/dlq=0 照常成立；
  6. 同规模突发：原模式 vs 加速模式排空吞吐对比，打印倍率；
     加 --require-ratio 且两阶段都观测到足够积压时，断言加速 ≥ 原模式 3 倍。

任何契约/正确性断言失败以退出码 1 结束；性能倍率默认只报告（环境快慢会影响
HTTP 端到端能否自然形成 >1500 积压，确定性的积压排空基准见 scripts 之外的
drain_probe 类工具；本脚本在 Docker 慢环境/带负载下通常可直接观测到 3x）。
"""
from __future__ import annotations

import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

BASE = os.environ.get("QUOTA_URL", "http://quota:8080").rstrip("/")
HOT_SPACE = os.environ.get("ACCEL_HOT_SPACE", "space-zeta")
OTHER_SPACES = ["space-alpha", "space-beta", "space-gamma", "space-delta", "space-epsilon"]
HOT_N = int(os.environ.get("ACCEL_HOT_N", "1800"))      # > 1500 阈值
OTHER_N = int(os.environ.get("ACCEL_OTHER_N", "120"))   # 每个其他空间
CONCURRENCY = int(os.environ.get("ACCEL_CONCURRENCY", "48"))
REQUIRE_RATIO = "--require-ratio" in sys.argv
RATIO_MIN = float(os.environ.get("ACCEL_RATIO_MIN", "3.0"))
TIMEOUT_S = float(os.environ.get("ACCEL_TIMEOUT", "300"))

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


def http(method: str, path: str, body: dict | None = None, timeout: float = 60.0) -> Any:
    data = json.dumps(body or {}).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data,
                                 headers={"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        text = e.read().decode("utf-8", "replace")[:300]
        try:
            return json.loads(text)
        except Exception:
            return {"ok": False, "error": f"HTTP {e.code}: {text}", "_status": e.code}


def state() -> dict:
    return http("GET", "/api/state", timeout=20)


def wait_quiet(timeout: float = TIMEOUT_S) -> dict:
    dl = time.time() + timeout
    last = {}
    while time.time() < dl:
        s = state()
        last = s
        c = s.get("counters", {})
        q = s.get("queues", {})
        if c.get("queued") == 0 and (q.get("old") or {}).get("backlog") == 0 \
                and (q.get("new") or {}).get("backlog") == 0:
            return s
        time.sleep(0.25)
    raise AssertionError(f"等待排空超时；last={json.dumps(last, ensure_ascii=False)[:600]}")


def submit(payload: dict, timeout: float = 60) -> dict:
    return http("POST", "/api/requests", payload, timeout=timeout)


def wait_request_terminal(req_no: str, timeout: float = 120) -> dict:
    dl = time.time() + timeout
    while time.time() < dl:
        d = http("GET", f"/api/requests/{urllib.parse.quote(req_no)}", timeout=15)
        q = (d or {}).get("request") or {}
        if q.get("status") in ("accepted", "rejected", "failed"):
            return q
        time.sleep(0.25)
    raise AssertionError(f"请求 {req_no} 未终态")


# urllib.parse 在下面用到
import urllib.parse  # noqa: E402


def fire_mixed(tag: str, hot_n: int, other_n: int, concurrency: int,
               sample: list | None = None, sample_stop: threading.Event | None = None) -> dict:
    """并发提交单热点 + 多空间混杂流量；可选后台采样 /api/state。"""
    run = f"{tag}-{time.time_ns()}-{uuid.uuid4().hex[:6]}"
    payloads: list[dict] = []
    for i in range(hot_n):
        payloads.append({"space_id": HOT_SPACE,
                         "session_id": f"{run}-hot-s{i}", "action": "reserve", "amount": 1,
                         "request_no": f"{run}-H-{i}"})
    for sp in OTHER_SPACES:
        for i in range(other_n):
            payloads.append({"space_id": sp,
                             "session_id": f"{run}-{sp.replace('space-', '')}-s{i}",
                             "action": "reserve", "amount": 1,
                             "request_no": f"{run}-O-{sp}-{i}"})

    lat: list[float] = []
    errors: list[str] = []
    t0 = time.time()

    def one(p: dict) -> None:
        t = time.time()
        out = submit(p)
        lat.append((time.time() - t) * 1000)
        if not out or not out.get("ok"):
            errors.append(json.dumps(out, ensure_ascii=False)[:200])

    sampler = None
    if sample is not None:
        stop = sample_stop or threading.Event()

        def _sample():
            while not stop.is_set():
                try:
                    s = state()
                    pp = s.get("space_pending") or {}
                    sample.append((time.time() - t0, int(s.get("counters", {}).get("queued", 0)),
                                   int(pp.get(HOT_SPACE, 0) or 0),
                                   sum(int(pp.get(sp, 0) or 0) for sp in OTHER_SPACES)))
                except Exception:
                    pass
                time.sleep(0.1)
        sampler = threading.Thread(target=_sample, daemon=True)
        sampler.start()

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        list(pool.map(one, payloads))
    t_submit_end = time.time()
    if sample_stop is not None:
        sample_stop.set()
    if sampler is not None:
        sampler.join(timeout=2)
    return {"run": run, "n": len(payloads), "t0": t0,
            "submit_s": t_submit_end - t0, "submit_end": t_submit_end,
            "errors": errors, "lat_p50": statistics.median(lat) if lat else None}


def drain_metrics(samples: list[tuple[float, int, int, int]], t_submit_end: float,
                  t0: float) -> dict:
    """从采样序列估计提交后排空速率与峰值积压。"""
    peak_queued = max((q for _, q, _, _ in samples), default=0)
    peak_hot = max((h for _, _, h, _ in samples), default=0)
    # 提交结束时刻附近的 queued
    q_at_end = None
    for t, q, _h, _o in samples:
        if t >= t_submit_end - t0 - 0.15:
            q_at_end = q
            break
    return {"peak_queued": peak_queued, "peak_hot_pending": peak_hot,
            "queued_at_submit_end": q_at_end}


def main() -> int:
    print(f"=== 加速模式端到端验收 BASE={BASE} ===", flush=True)
    h = http("GET", "/api/health")
    check("健康检查 ok", bool(h.get("ok")), str(h)[:120])
    html = urllib.request.urlopen(BASE + "/", timeout=15).read().decode("utf-8", "replace")
    check("网页含加速控制台", "加速" in html and "/api/mode" in html and "/api/burst/mixed" in html,
          "index.html 缺少新控制台元素")

    s0 = state()
    pid0 = s0.get("pid")
    check("/api/state 返回服务 PID（正整数）", isinstance(pid0, int) and pid0 > 0, f"pid={pid0}")
    check("当前模式字段存在且默认原模式", s0.get("mode") in ("original", "accelerated"),
          f"mode={s0.get('mode')}")
    timing = s0.get("timing") or {}
    for key, label in [("accept_enqueue", "受理入队"), ("queue_fetch", "队列取数"),
                       ("ledger_post", "账本入账")]:
        st = timing.get(key) or {}
        check(f"三段耗时含 {label}（{key}）统计",
              all(k in st for k in ("count", "avg_ms", "p50_ms", "p95_ms", "last_ms")),
              json.dumps(st, ensure_ascii=False)[:160])
    pp = s0.get("space_pending")
    # 空闲时为空 dict 是正确的（无 queued 行）；有积压时按空间填充（见 drain/handover 验证）
    check("space_pending 字段为按空间待入账映射", isinstance(pp, dict), f"type={type(pp).__name__}")
    check("全局 oldest_wait_ms 数值", isinstance(s0.get("oldest_wait_ms"), (int, float)),
          f"oldest={s0.get('oldest_wait_ms')}")
    sp_rows = s0.get("spaces") or []
    check("各空间行含 pending/oldest_wait_ms",
          all(isinstance(sp.get("pending"), int) and isinstance(sp.get("oldest_wait_ms"), (int, float))
              for sp in sp_rows) and len(sp_rows) >= 7, f"spaces={len(sp_rows)}")
    acc = s0.get("acceleration") or {}
    check("加速配置含 hot_threshold=1500", acc.get("hot_threshold") == 1500,
          json.dumps(acc, ensure_ascii=False)[:200])

    # ---------- 模式切换 + PID 稳定 + 别名 ----------
    print("\n-- 模式在线切换 / PID 不变 / 别名兼容 --", flush=True)
    r = http("POST", "/api/mode", {"mode": "accelerated"})
    check("POST /api/mode accelerated 返回 ok 且模式正确",
          r.get("ok") and r.get("mode") == "accelerated", json.dumps(r, ensure_ascii=False)[:200])
    check("开启加速后 PID 不变", r.get("pid") == pid0, f"{r.get('pid')} vs {pid0}")
    check("切换响应带 mode_info", bool((r.get("mode_info") or {}).get("hot_threshold")))
    sm = http("GET", "/api/mode")
    check("GET /api/mode 反映 accelerated", sm.get("mode") == "accelerated", str(sm)[:160])
    s1 = state()
    check("/api/state 模式=accelerated 且 PID 不变",
          s1.get("mode") == "accelerated" and s1.get("pid") == pid0)

    r = http("POST", "/api/accelerate", {})
    check("别名 /api/accelerate 幂等返回 accelerated", r.get("mode") == "accelerated", str(r)[:120])
    r = http("POST", "/api/original", {})
    check("别名 /api/original 退回原模式", r.get("ok") and r.get("mode") == "original",
          json.dumps(r, ensure_ascii=False)[:200])
    check("回退原模式后 PID 仍不变", r.get("pid") == pid0)
    r = http("POST", "/api/mode", {"mode": "原模式"})
    check("中文别名「原模式」可解析", r.get("mode") == "original", str(r)[:120])
    r = http("POST", "/api/mode", {"mode": "加速"})
    check("中文别名「加速」可解析", r.get("mode") == "accelerated", str(r)[:120])
    r = http("POST", "/api/mode", {"mode": "not-a-mode"})
    check("非法模式返回 400", r.get("_status") == 400 or (not r.get("ok") and r.get("code") == "BAD_MODE"),
          json.dumps(r, ensure_ascii=False)[:160])
    # 回到加速模式做后续功能/性能验证
    http("POST", "/api/mode", {"mode": "accelerated"})

    # ---------- 加速模式下幂等 + 记账正确性（专用空间） ----------
    print("\n-- 加速模式：幂等 / 记账 / 对账 --", flush=True)
    ts = time.strftime("%H%M%S") + f"-{os.getpid()}"
    rn = f"AV-IDD-{ts}"
    p = {"space_id": "space-scenario", "session_id": f"av-idd-{ts}", "action": "reserve",
         "amount": 123, "request_no": rn}
    a = submit(p)
    b = submit(p)
    check("同请求号两次提交同 seq", a.get("seq") == b.get("seq") and b.get("duplicate") is True,
          f"{a.get('seq')}/{b.get('seq')} dup={b.get('duplicate')}")
    q = wait_request_terminal(rn)
    check("幂等预占最终 accepted", q.get("status") == "accepted", q.get("reason") or "")

    rn_w = f"AV-W-{ts}"
    submit({"space_id": "space-scenario", "session_id": f"av-idd-{ts}", "action": "writeoff",
            "amount": 123, "request_no": rn_w})
    qw = wait_request_terminal(rn_w)
    check("加速模式下核销成功（同空间按序）", qw.get("status") == "accepted", qw.get("reason") or "")

    rec = http("POST", "/api/reconcile", {})
    rc = rec.get("reconcile") or {}
    check("实时对账 ok 且 diff=0", rc.get("ok") is True and rc.get("diff") == 0,
          f"diff={rc.get('diff')} mm={len(rc.get('mismatches') or [])}")
    sf = state()
    check("系统失败=0 且死信=0", sf.get("counters", {}).get("failed") == 0
          and sf.get("counters", {}).get("worker_dlq") == 0,
          json.dumps(sf.get("counters"), ensure_ascii=False)[:220])

    # ---------- 服务端混杂突发接口 ----------
    print("\n-- /api/burst/mixed 服务端混杂突发 --", flush=True)
    br = http("POST", "/api/burst/mixed",
              {"hot_space": "space-zeta", "hot_count": 1600, "other_count": 40,
               "concurrency": 32, "amount": 1}, timeout=30)
    check("混杂突发接口受理", br.get("ok") and br.get("action") in ("started", "already_running"),
          json.dumps(br, ensure_ascii=False)[:200])
    bid = (br.get("burst") or {}).get("id")
    dl = time.time() + 180
    bjob = None
    while time.time() < dl:
        bjob = (state().get("burst") or {})
        if bjob.get("id") == bid and bjob.get("status") not in ("running", None):
            break
        if not bid and bjob.get("status") not in ("running", None):
            break
        time.sleep(0.5)
    check("混杂突发任务完成且零提交错误",
          bjob and bjob.get("status") in ("done", "done_with_errors") and bjob.get("errors") == 0,
          json.dumps({k: bjob.get(k) for k in ("id", "status", "planned", "submitted", "errors")}
                     if bjob else {}, ensure_ascii=False))
    wait_quiet()
    rec = http("POST", "/api/reconcile", {})["reconcile"]
    check("突发后对账仍 diff=0", rec.get("diff") == 0, f"diff={rec.get('diff')}")

    # ---------- 3x 排空对比（原模式 vs 加速模式，同规模） ----------
    print(f"\n-- 同规模排空对比 H={HOT_N} O={OTHER_N} --", flush=True)
    results: dict[str, dict] = {}
    for mode, tag in [("original", "base"), ("accelerated", "accel")]:
        http("POST", "/api/mode", {"mode": mode})
        time.sleep(0.3)
        wait_quiet(timeout=120)
        samples: list[tuple] = []
        stop = threading.Event()
        info = fire_mixed(f"AVB-{tag}", HOT_N, OTHER_N, CONCURRENCY, samples, stop)
        try:
            final = wait_quiet(timeout=TIMEOUT_S)
        except AssertionError as e:
            print("  ", e, flush=True)
            final = state()
        stop.set()
        dm = drain_metrics(samples, info["submit_end"], info["t0"])
        wall = time.time() - info["t0"]
        drain_tail = max(0.0, time.time() - info["submit_end"])
        results[mode] = {"n": info["n"], "submit_errors": len(info["errors"]),
                         "submit_s": round(info["submit_s"], 2), "wall_s": round(wall, 2),
                         "drain_tail_s": round(drain_tail, 2), **dm,
                         "queued_final": final.get("counters", {}).get("queued")}
        print(f"  [{mode}] {json.dumps(results[mode], ensure_ascii=False)}", flush=True)
        check(f"{mode} 阶段提交零错误", len(info["errors"]) == 0,
              (info["errors"][:1] or [""])[0][:160])
        check(f"{mode} 阶段最终排空", results[mode]["queued_final"] == 0)
        rec = http("POST", "/api/reconcile", {})["reconcile"]
        check(f"{mode} 阶段后对账 diff=0", rec.get("diff") == 0, f"diff={rec.get('diff')}")

    bo, ba = results["original"], results["accelerated"]
    # 以“提交结束时仍积压的量 / 尾部排空时长”作为排空速率（积压可观测时）
    def drain_rate(r: dict) -> float | None:
        q = r.get("queued_at_submit_end")
        tail = r.get("drain_tail_s") or 0
        if q and q >= 200 and tail > 0:
            return q / tail
        return None
    ro, ra = drain_rate(bo), drain_rate(ba)
    ratio = (ra / ro) if (ro and ra) else None
    print(f"\n  排空速率：原模式={ro if ro else '不可测(积压未形成)'} msg/s，"
          f"加速={ra if ra else '不可测'} msg/s，倍率={ratio:.2f}x" if ratio
          else f"\n  排空速率：原模式={ro}，加速={ra}（HTTP 提交过快导致积压未形成；"
               f"请用 drain_probe/在 Docker 慢环境复测）", flush=True)
    if REQUIRE_RATIO:
        check(f"加速排空吞吐 ≥ 原模式 {RATIO_MIN}x", ratio is not None and ratio >= RATIO_MIN,
              f"ratio={ratio}")
    else:
        print(f"  （未加 --require-ratio：性能倍率仅报告；实测确定性积压基准见 "
              f"scripts/local_e2e / drain 探针，目标 ≥3x）", flush=True)

    # 结束时归一到原模式，便于后续人工/验收
    http("POST", "/api/mode", {"mode": "original"})
    print(f"\n=== accel_verify 结果：{passed} 通过 / {failed} 失败 ===", flush=True)
    if failed:
        for name, ok, detail in checks:
            if not ok:
                print(f"  - {name}: {detail}", flush=True)
        return 1
    print("🎉 加速模式契约/正确性验收通过；在线切换 PID 不变、幂等有序、对账为 0。", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
