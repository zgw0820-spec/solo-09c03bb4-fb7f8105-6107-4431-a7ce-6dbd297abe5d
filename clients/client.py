"""并发客户端：对配额服务持续发起混合流量。

特性：
- 多线程并发提交 reserve/writeoff/release，请求含 space_id/session_id/action/request_no/amount；
- 网络失败用同一 request_no 重试（服务端幂等返回原流水号、不重复入队）；
- 约 20% 请求附带同请求号重发，校验返回的 seq 与首次一致；
- 混合确定性业务拒绝场景（核销超预占、对未知会话结算）；
- 周期性突发一批完整 reserve->writeoff 生命周期，制造两队列积压供切流演示；
- 仅依赖 Python 标准库，便于在精简容器中运行。
"""
from __future__ import annotations

import json
import os
import random
import statistics
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

QUOTA_URL = os.environ.get("QUOTA_URL", "http://quota:8080").rstrip("/")
THREADS = int(os.environ.get("CLIENT_THREADS", "8"))
LOAD_SECONDS = float(os.environ.get("LOAD_SECONDS", "0"))  # 0 = 永久运行
ROUND_INTERVAL = float(os.environ.get("ROUND_INTERVAL", "0.15"))  # 每轮间隔（限速）
BURST_EVERY = float(os.environ.get("BURST_EVERY", "45"))
BURST_SIZE = int(os.environ.get("BURST_SIZE", "240"))
SPACES = ["space-alpha", "space-beta", "space-gamma", "space-delta", "space-epsilon", "space-zeta"]


class ClientError(RuntimeError):
    pass


class QuotaClient:
    def __init__(self, base_url: str = QUOTA_URL, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._lock = threading.Lock()
        self.http_errors = 0
        self.duplicate_seq_mismatch = 0
        self.submitted = 0
        self.duplicate_resends = 0

    def _post_once(self, payload: dict[str, Any]) -> dict[str, Any]:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + "/api/requests", data=data,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def submit(self, payload: dict[str, Any], retries: int = 4) -> dict[str, Any]:
        """提交请求；网络/5xx 时用同一 request_no 重试（幂等）。"""
        last_err: Exception | None = None
        for attempt in range(retries):
            try:
                out = self._post_once(payload)
                with self._lock:
                    self.submitted += 1
                return out
            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", "replace")[:200]
                # 4xx 是请求本身问题，不重试（除 429/503）
                if e.code in (429, 503, 502, 504):
                    last_err = ClientError(f"HTTP {e.code}: {body}")
                    time.sleep(0.2 * (attempt + 1))
                    continue
                with self._lock:
                    self.http_errors += 1
                raise ClientError(f"HTTP {e.code}: {body}") from e
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                last_err = e
                with self._lock:
                    self.http_errors += 1
                time.sleep(0.2 * (attempt + 1))
        raise ClientError(f"submit failed after retries: {last_err}")

    def get_json(self, path: str, timeout: float = 10.0) -> dict[str, Any]:
        with urllib.request.urlopen(self.base_url + path, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def wait_healthy(self, timeout_s: float = 120.0) -> None:
        deadline = time.time() + timeout_s
        last = ""
        while time.time() < deadline:
            try:
                h = self.get_json("/api/health", timeout=5)
                if h.get("ok"):
                    return
            except Exception as e:  # noqa: BLE001
                last = str(e)
            time.sleep(1.0)
        raise RuntimeError(f"quota service not healthy at {self.base_url}: {last}")

    def submit_idempotent_check(self, payload: dict[str, Any]) -> dict[str, Any]:
        """提交并故意用同一 request_no 再发一次，校验返回同一 seq。"""
        first = self.submit(payload)
        with self._lock:
            self.duplicate_resends += 1
        second = self.submit(payload)
        if first.get("seq") != second.get("seq") or second.get("queue") != first.get("queue"):
            with self._lock:
                self.duplicate_seq_mismatch += 1
            raise ClientError(
                f"idempotency violation for {payload.get('request_no')}: "
                f"first={first} second={second}"
            )
        if not second.get("duplicate"):
            # 第二次应被识别为重复（若服务已处理完仍会走 conflict 分支返回 duplicate=True）
            with self._lock:
                self.duplicate_seq_mismatch += 1
        return first


def _unique_req(prefix: str) -> str:
    return f"{prefix}-{time.time_ns() % 10**12}-{uuid.uuid4().hex[:8]}"


def random_lifecycle_payloads(worker_id: int, cycle: int) -> list[dict[str, Any]]:
    """生成一个演员周期的请求序列（含正常生命周期与确定性拒绝场景）。"""
    rnd = random.Random(f"{worker_id}-{cycle}-{uuid.uuid4().hex[:6]}")
    space = SPACES[rnd.randrange(len(SPACES))]
    session = f"c{worker_id}-{cycle}-{uuid.uuid4().hex[:10]}"
    req_reserve = _unique_req(f"R{worker_id}")
    r = rnd.randint(1, 120)
    reqs: list[dict[str, Any]] = [
        {"space_id": space, "session_id": session, "action": "reserve",
         "amount": r, "request_no": req_reserve},
    ]
    roll = rnd.random()
    if roll < 0.55:
        actual = rnd.randint(0, r)  # 合法核销（<= 预占）
        reqs.append({"space_id": space, "session_id": session, "action": "writeoff",
                     "amount": actual, "request_no": _unique_req(f"W{worker_id}")})
    elif roll < 0.85:
        reqs.append({"space_id": space, "session_id": session, "action": "release",
                     "amount": 0, "request_no": _unique_req(f"RL{worker_id}")})
    else:
        # 核销超过预占 → 业务拒绝，额度不变
        reqs.append({"space_id": space, "session_id": session, "action": "writeoff",
                     "amount": r + rnd.randint(1, 500), "request_no": _unique_req(f"WB{worker_id}")})

    # 少量对未知会话的结算 → 拒绝
    if rnd.random() < 0.12:
        ghost = f"ghost-{uuid.uuid4().hex[:10]}"
        action = rnd.choice(["writeoff", "release"])
        reqs.append({"space_id": space, "session_id": ghost, "action": action,
                     "amount": rnd.randint(1, 100), "request_no": _unique_req(f"G{worker_id}")})

    # 约 20% 的周期对预占请求做同号重发（幂等校验）
    if rnd.random() < 0.2:
        reqs.append(("DUP", dict(reqs[0])))  # 标记：由 runner 走 idempotent 路径
    return reqs


def run_burst(client: QuotaClient, size: int = BURST_SIZE, tag: str = "BURST") -> dict[str, int]:
    """并发突发 size 个完整 reserve->writeoff 小生命周期，快速制造队列积压。"""
    start = time.time()
    reserves: list[dict[str, Any]] = []
    writeoffs: list[dict[str, Any]] = []
    for i in range(size):
        space = SPACES[i % len(SPACES)]
        session = f"{tag.lower()}-{time.time_ns() % 10**9}-{i}-{uuid.uuid4().hex[:6]}"
        r = 1 + (i % 5)  # 1..5，保证各空间额度充足
        rn = f"{tag}-R-{time.time_ns()}-{i}-{uuid.uuid4().hex[:6]}"
        reserves.append({"space_id": space, "session_id": session, "action": "reserve",
                        "amount": r, "request_no": rn})
        writeoffs.append({"space_id": space, "session_id": session, "action": "writeoff",
                         "amount": r, "request_no": f"{tag}-W-{time.time_ns()}-{i}-{uuid.uuid4().hex[:6]}"})

    errors = 0
    seqs: list[int] = []
    with ThreadPoolExecutor(max_workers=min(32, size)) as pool:
        futs = [pool.submit(client.submit, p) for p in reserves]
        for f in futs:
            try:
                out = f.result()
                seqs.append(int(out["seq"]))
            except Exception:  # noqa: BLE001
                errors += 1
    # 核销紧随其后（seq 必然更大；worker 按序闸门保证先预占后核销）
    with ThreadPoolExecutor(max_workers=min(32, size)) as pool:
        futs = [pool.submit(client.submit, p) for p in writeoffs]
        for f in futs:
            try:
                f.result()
            except Exception:  # noqa: BLE001
                errors += 1
    return {"size": size, "errors": errors, "elapsed_s": round(time.time() - start, 2),
            "min_seq": min(seqs) if seqs else 0, "max_seq": max(seqs) if seqs else 0}


class LoadRunner:
    def __init__(self, client: QuotaClient, threads: int = THREADS, duration: float = LOAD_SECONDS):
        self.client = client
        self.threads = threads
        self.duration = duration
        self.stop = threading.Event()
        self.cycle_count = 0
        self.cycle_lock = threading.Lock()
        self.latencies: list[float] = []
        self.lat_lock = threading.Lock()
        self.started_at = time.time()

    def _worker(self, wid: int) -> None:
        cycle = 0
        while not self.stop.is_set():
            if self.duration > 0 and time.time() - self.started_at > self.duration:
                return
            cycle += 1
            payloads = random_lifecycle_payloads(wid, cycle)
            for item in payloads:
                if isinstance(item, tuple) and item[0] == "DUP":
                    try:
                        self.client.submit_idempotent_check(item[1])
                    except Exception as e:  # noqa: BLE001
                        print(f"[client] wid={wid} idempotency error: {e}", flush=True)
                else:
                    t0 = time.time()
                    try:
                        self.client.submit(item)
                        with self.lat_lock:
                            self.latencies.append((time.time() - t0) * 1000)
                    except Exception as e:  # noqa: BLE001
                        print(f"[client] wid={wid} submit error: {e}", flush=True)
            with self.cycle_lock:
                self.cycle_count += 1
            time.sleep(ROUND_INTERVAL * random.random())

    def _burst_loop(self) -> None:
        while not self.stop.is_set():
            if self.stop.wait(BURST_EVERY):
                return
            if self.duration > 0 and time.time() - self.started_at > self.duration:
                return
            info = run_burst(self.client, BURST_SIZE)
            print(f"[client] scheduled burst done: {info}", flush=True)

    def _reporter(self) -> None:
        last_sub = 0
        while not self.stop.wait(5):
            with self.cycle_lock:
                cycles = self.cycle_count
            with self.client._lock:
                sub = self.client.submitted
                herr = self.client.http_errors
                mismatch = self.client.duplicate_seq_mismatch
                dup = self.client.duplicate_resends
            with self.lat_lock:
                lat = self.latencies[-2000:]
            p50 = statistics.median(lat) if lat else 0
            rate = (sub - last_sub) / 5
            last_sub = sub
            print(f"[stats] t={time.time()-self.started_at:6.0f}s cycles={cycles} "
                  f"submitted={sub} rate={rate:5.1f}/s p50={p50:6.1f}ms "
                  f"http_errors={herr} dup_resends={dup} dup_mismatch={mismatch}", flush=True)

    def run(self) -> int:
        self.client.wait_healthy()
        print(f"[client] target={QUOTA_URL} threads={self.threads} duration={self.duration or 'forever'} "
              f"burst_every={BURST_EVERY} burst_size={BURST_SIZE}", flush=True)
        workers = [threading.Thread(target=self._worker, args=(i,), name=f"load-{i}", daemon=True)
                   for i in range(self.threads)]
        for w in workers:
            w.start()
        burst_t = threading.Thread(target=self._burst_loop, name="burst", daemon=True)
        burst_t.start()
        rep = threading.Thread(target=self._reporter, name="reporter", daemon=True)
        rep.start()

        try:
            while True:
                if self.duration > 0 and time.time() - self.started_at > self.duration:
                    self.stop.set()
                    break
                if not any(w.is_alive() for w in workers):
                    break
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop.set()
        self.stop.set()
        for w in workers:
            w.join(timeout=10)
        with self.client._lock:
            mismatch = self.client.duplicate_seq_mismatch
            herr = self.client.http_errors
        print(f"[client] finished. submitted={self.client.submitted} http_errors={herr} "
              f"dup_mismatch={mismatch}", flush=True)
        # 负载生成器自身的失败不计入服务端“零失败”验收；幂等不一致才是客户端严重错误
        return 1 if mismatch > 0 else 0


def main() -> int:
    client = QuotaClient()
    runner = LoadRunner(client)
    return runner.run()


if __name__ == "__main__":
    raise SystemExit(main())
