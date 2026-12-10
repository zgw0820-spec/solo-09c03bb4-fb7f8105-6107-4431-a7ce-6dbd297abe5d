"""入账 Worker：双队列、每空间流水号闸门的有序调度器，支持两种在线调度模式。

两种模式（进程内可经 /api/mode 即时切换，PID 不变、不重启、不等待积压排空）：

* ``original``（默认，原模式）：单线程每个调度周期全量扫描 old/new 两个队列，
  批量查询每空间最小 queued seq；仅当消息 seq == 其空间当前最小未处理流水时候选，
  在所有候选中取全局最小 seq 处理一笔。语义与历史版本完全一致。
  痛点：积压越大，每笔都要 LRANGE 全量 + 解码全部消息 + ANY 状态查询（近 O(n²)），
  且全局只取最小号一笔，热点空间的低号积压会把其他空间的就绪请求一起挡住。

* ``accelerated``（加速模式）：
  1. 顺序闸门改以数据库为权威：每个空间取最小的至多 ACCEL_BATCH 笔 queued 流水，
     同组严格按 seq 顺序在**一个 DB 事务**内依次 apply（同空间顺序不变、幂等不变）；
  2. 不同空间的批次提交到有界线程池**并行入账**——每个空间任一时刻只有一批在途，
     因此同空间仍严格按流水号推进，而热点空间的深积压不再占用/阻塞其他空间；
  3. 认领按 request_log.queue_payload 精确定位（LREM 精确匹配 + inflight），
     不再每笔全量扫描 Redis；另以低频清扫清理终态重复投递；
  4. 热点公平：热点空间（待入账 > ACCEL_HOT_THRESHOLD）每轮也只取一个有序批次，
     所有空间的队首组在同一调度轮派发，非热点空间的新请求无需等待热点排空。

切回 original 时，加速线程池中的在途批次会自行提交/确认；原调度循环只扫描
pending（已认领消息在 inflight），双方靠“pending→inflight 精确认领 + DB 闸门 +
行锁 + 幂等状态检查”安全交接，不会重复入账。
"""
from __future__ import annotations

import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from . import accounting, db
from .config import CONFIG
from .queue import MessageQueue, QueueUnavailable, decode_envelope
from .timing import STAGE_FETCH, STAGE_LEDGER, TIMING

log = logging.getLogger("quota.worker")

ACCEL_DEBUG = __import__("os").environ.get("ACCEL_DEBUG") == "1"


def _dbg(msg: str) -> None:
    if ACCEL_DEBUG:
        log.warning("ACCELDBG %s", msg)

MODE_ORIGINAL = "original"
MODE_ACCELERATED = "accelerated"

_MODE_ALIASES = {
    "original": MODE_ORIGINAL, "old": MODE_ORIGINAL, "default": MODE_ORIGINAL,
    "normal": MODE_ORIGINAL, "baseline": MODE_ORIGINAL, "legacy": MODE_ORIGINAL,
    "原模式": MODE_ORIGINAL, "原始模式": MODE_ORIGINAL, "普通模式": MODE_ORIGINAL,
    "旧模式": MODE_ORIGINAL, "标准模式": MODE_ORIGINAL, "off": MODE_ORIGINAL,
    "false": MODE_ORIGINAL, "0": MODE_ORIGINAL, "disable": MODE_ORIGINAL,
    "disabled": MODE_ORIGINAL, "fallback": MODE_ORIGINAL, "rollback": MODE_ORIGINAL,
    "accelerated": MODE_ACCELERATED, "accel": MODE_ACCELERATED, "fast": MODE_ACCELERATED,
    "fastlane": MODE_ACCELERATED, "turbo": MODE_ACCELERATED, "parallel": MODE_ACCELERATED,
    "optimized": MODE_ACCELERATED, "optimization": MODE_ACCELERATED,
    "on": MODE_ACCELERATED, "true": MODE_ACCELERATED, "1": MODE_ACCELERATED,
    "enable": MODE_ACCELERATED, "enabled": MODE_ACCELERATED, "hotfair": MODE_ACCELERATED,
    "加速": MODE_ACCELERATED, "加速模式": MODE_ACCELERATED, "优化": MODE_ACCELERATED,
    "优化模式": MODE_ACCELERATED, "并行模式": MODE_ACCELERATED, "快速模式": MODE_ACCELERATED,
    "开启加速": MODE_ACCELERATED, "高性能": MODE_ACCELERATED,
}


def normalize_mode(raw: Any) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        return MODE_ACCELERATED if raw else MODE_ORIGINAL
    key = str(raw).strip().lower().replace("-", "_").replace(" ", "_")
    # 中文别名在 replace 后不受影响（无空格）
    return _MODE_ALIASES.get(key) or _MODE_ALIASES.get(str(raw).strip())


class Worker:
    def __init__(self, queues: dict[str, MessageQueue]):
        self.queues = queues
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.submit_lock = threading.Lock()  # 兼容外部引用（受理串行化在 Service 内）

        # 内存指标（权威计数另由 request_log 聚合提供）
        self.last_seq: int | None = None
        self.last_processed_at: float | None = None
        self.applied = 0
        self.accepted = 0
        self.rejected = 0
        self.duplicates = 0
        self.errors = 0
        self.dlq = 0
        self._retry_attempts: dict[int, int] = {}
        self._retry_lock = threading.Lock()
        self._queue_down_logged: set[str] = set()

        # ---- 在线调度模式与加速引擎状态 ----
        initial = normalize_mode(CONFIG.initial_mode) or MODE_ORIGINAL
        self._mode = initial
        self._mode_lock = threading.RLock()
        self.mode_since = time.time()
        # 新工作/模式切换/批次完成时唤醒调度循环，避免固定轮询延迟
        self.wake = threading.Event()
        self._pool: ThreadPoolExecutor | None = None
        self._pool_lock = threading.Lock()
        # 已被加速调度器认领、批次尚在入账的 seq 集合
        self._active_seqs: set[int] = set()
        self._active_lock = threading.Lock()
        self._last_sweep = 0.0
        self.accel_batches = 0
        self.accel_claimed = 0
        self.swept_stale = 0
        self.claim_repairs = 0

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        self.recover_inflight()
        self.thread = threading.Thread(target=self.run, name="quota-worker", daemon=True)
        self.thread.start()
        log.info("worker thread started (initial mode=%s)", self._mode)

    def stop(self) -> None:
        self.stop_event.set()
        self.wake.set()
        with self._pool_lock:
            if self._pool is not None:
                try:
                    self._pool.shutdown(wait=False, cancel_futures=True)
                except TypeError:  # Python <3.9 无 cancel_futures
                    self._pool.shutdown(wait=False)

    def recover_inflight(self) -> None:
        """进程/容器重启后，把遗留 inflight 消息放回 pending 重新调度（入账幂等）。"""
        for name, q in self.queues.items():
            try:
                n = q.recover_inflight()
                if n:
                    log.warning("recovered %s inflight messages from queue %s", n, name)
            except QueueUnavailable as e:
                log.warning("recover inflight for %s failed: %s", name, e)

    # ------------------------------------------------------------------ mode
    @property
    def mode(self) -> str:
        with self._mode_lock:
            return self._mode

    def set_mode(self, raw: Any) -> str:
        new_mode = normalize_mode(raw)
        if new_mode is None:
            raise ValueError(f"未知调度模式: {raw!r}")
        with self._mode_lock:
            changed = new_mode != self._mode
            old = self._mode
            self._mode = new_mode
            self.mode_since = time.time()
        if new_mode == MODE_ACCELERATED:
            self._ensure_pool()
        # 近期耗时窗口按模式分段，便于控制台观察切换后的真实耗时
        TIMING.reset_windows()
        self.wake.set()
        log.info("scheduling mode %s -> %s (changed=%s, pid=%s)",
                 old, new_mode, changed, __import__("os").getpid())
        return new_mode

    def kick(self) -> None:
        """受理入队后调用：立即唤醒调度循环取新数据。"""
        self.wake.set()

    def _ensure_pool(self) -> ThreadPoolExecutor:
        with self._pool_lock:
            if self._pool is None:
                workers = max(2, int(CONFIG.accel_workers))
                self._pool = ThreadPoolExecutor(
                    max_workers=workers, thread_name_prefix="quota-ledger")
                log.info("accel ledger pool started: workers=%s batch=%s hot_threshold=%s",
                         workers, CONFIG.accel_batch, CONFIG.accel_hot_threshold)
            return self._pool

    def mode_info(self) -> dict[str, Any]:
        with self._active_lock:
            active = len(self._active_seqs)
        with self._pool_lock:
            pool_size = self._pool._max_workers if self._pool is not None else 0
        is_accel = self.mode == MODE_ACCELERATED
        return {
            "mode": self.mode,
            "enabled": is_accel,
            "accelerated": is_accel,
            "mode_name": "加速模式" if is_accel else "原模式",
            "mode_label": "加速模式（空间并行·热点公平·同空间按序批入账）"
                          if is_accel
                          else "原模式（单线程全局最小流水逐笔调度）",
            "mode_since": self.mode_since,
            "changed": True,
            "accel_workers": max(2, int(CONFIG.accel_workers)),
            "pool_size": pool_size,
            "accel_batch": max(1, int(CONFIG.accel_batch)),
            "hot_threshold": int(CONFIG.accel_hot_threshold),
            "active_seqs": active,
            "accel_batches": self.accel_batches,
            "accel_claimed": self.accel_claimed,
            "swept_stale": self.swept_stale,
            "claim_repairs": self.claim_repairs,
        }

    # ------------------------------------------------------------------ loop
    def run(self) -> None:
        while not self.stop_event.is_set():
            mode = self.mode
            try:
                if mode == MODE_ACCELERATED:
                    progressed = self.tick_accel()
                    # 批次完成会 wake；空闲/无进展时按短轮询兜底
                    self.wake.wait(0.002 if progressed else CONFIG.accel_poll_interval)
                else:
                    progressed = self.tick_original()
                    if not progressed:
                        self.wake.wait(CONFIG.worker_poll_interval)
                    else:
                        # 有进展也短暂让出，给新入队/其他线程机会；wake 可立即唤醒
                        self.wake.wait(0.0)
                self.wake.clear()
            except Exception as e:  # noqa: BLE001
                self.errors += 1
                log.exception("worker tick error (mode=%s): %s", mode, e)
                self.stop_event.wait(0.2)
                self.wake.clear()

    # ================================================================== original
    def tick_original(self) -> bool:
        # 1) 扫描两队列（队列取数阶段计时；积压越大该段越贵——正是原模式的瓶颈之一）
        t_fetch = time.perf_counter()
        scanned: list[tuple[str, str, dict[str, Any]]] = []  # (qname, raw, env)
        for name, q in self.queues.items():
            try:
                raws = q.peek_all()
                if name in self._queue_down_logged:
                    self._queue_down_logged.discard(name)
                    log.info("queue %s is reachable again", name)
            except QueueUnavailable as e:
                if name not in self._queue_down_logged:
                    self._queue_down_logged.add(name)
                    log.warning("queue %s unavailable during scan: %s", name, e)
                continue
            for raw in raws:
                try:
                    env = decode_envelope(raw)
                    scanned.append((name, raw, env))
                except (json.JSONDecodeError, ValueError) as e:
                    log.error("poison message in %s (bad json): %s; dead-letter", name, e)
                    self._poison(q, raw)
        if scanned:
            TIMING.record(STAGE_FETCH, (time.perf_counter() - t_fetch) * 1000.0)
        if not scanned:
            return False

        seqs = [int(env["seq"]) for _, _, env in scanned]
        # 2) 批量取流水状态 + 每空间顺序闸门
        status_map = self._seq_status_map(seqs)
        gates = {
            r["space_id"]: int(r["g"])
            for r in db.fetch_all(
                "SELECT space_id, min(seq) AS g FROM request_log "
                "WHERE status='queued' GROUP BY space_id"
            )
        }

        # 3) 选出可入账候选
        candidates: list[tuple[int, str, str, dict[str, Any]]] = []
        stale: list[tuple[str, str]] = []
        for qname, raw, env in scanned:
            seq = int(env["seq"])
            st = status_map.get(seq)
            if st in ("accepted", "rejected", "failed"):
                stale.append((qname, raw))
                continue
            if st is None:
                # 流水不存在：毒消息
                stale.append((qname, raw))
                continue
            if gates.get(env["space_id"]) == seq:
                candidates.append((seq, qname, raw, env))

        # 先清理重复/终态投递
        for qname, raw in stale:
            q = self.queues[qname]
            try:
                q.remove_exact(raw)
                self.duplicates += 1
            except QueueUnavailable:
                pass

        if not candidates:
            return False  # 都在等更低序号的同空间流水（可能尚未入队）

        candidates.sort(key=lambda x: x[0])
        seq, qname, raw, env = candidates[0]
        return self.process_one(seq, qname, raw, env)

    def _seq_status_map(self, seqs: list[int]) -> dict[int, str]:
        if not seqs:
            return {}
        # ANY 数组去重
        uniq = list(set(seqs))
        rows = db.fetch_all(
            "SELECT seq, status FROM request_log WHERE seq = ANY(%s)", (uniq,)
        )
        return {int(r["seq"]): r["status"] for r in rows}

    # ------------------------------------------------------------- one message
    def process_one(self, seq: int, qname: str, raw: str, env: dict[str, Any]) -> bool:
        q = self.queues[qname]
        # 精确认领：从 pending 删除并放入 inflight（队列取数/认领计时）
        t_claim = time.perf_counter()
        removed = q.remove_exact(raw)
        TIMING.record(STAGE_FETCH, (time.perf_counter() - t_claim) * 1000.0)
        if removed == 0:
            # 已被别的路径处理（单 worker 下极少），重新扫描
            return False
        q.push_inflight(raw)

        try:
            t_led = time.perf_counter()
            with db.transaction() as conn:
                outcome = accounting.apply_envelope(conn, env)
            TIMING.record(STAGE_LEDGER, (time.perf_counter() - t_led) * 1000.0)
            # 事务已提交 → 确认
            q.ack_inflight(raw)
        except Exception as e:  # noqa: BLE001
            self.errors += 1
            log.exception("apply seq=%s from %s failed: %s", seq, qname, e)
            self._handle_failure(seq, q, raw)
            return True

        self._record_outcome(seq, outcome)
        if not outcome.get("skipped") and outcome.get("decision") in ("accepted", "rejected"):
            self._bump_metric("messages_applied", 1)
        if CONFIG.worker_message_delay_ms > 0:
            time.sleep(CONFIG.worker_message_delay_ms / 1000.0)
        return True

    def _record_outcome(self, seq: int, outcome: dict[str, Any]) -> str:
        """更新内存指标，返回该笔的决策类别（accepted/rejected/skipped/...）。

        注意：app_metrics 的持久化计数由调用方按路径批量/逐笔调用 _bump_metric，
        避免加速批处理中每笔一次额外事务拖慢同空间流水线。
        """
        self.applied += 1
        if self.last_seq is None or seq > self.last_seq:
            self.last_seq = seq
        self.last_processed_at = time.time()
        with self._retry_lock:
            self._retry_attempts.pop(seq, None)
        if outcome.get("skipped"):
            self.duplicates += 1
            return "skipped"
        if outcome.get("decision") == "accepted":
            self.accepted += 1
            return "accepted"
        if outcome.get("decision") == "rejected":
            self.rejected += 1
            return "rejected"
        return outcome.get("decision") or "unknown"

    def _handle_failure(self, seq: int, q: MessageQueue, raw: str) -> None:
        with self._retry_lock:
            attempts = self._retry_attempts.get(seq, 0) + 1
            self._retry_attempts[seq] = attempts
        try:
            q.ack_inflight(raw)
        except QueueUnavailable:
            pass
        if attempts >= CONFIG.max_attempts:
            log.error("seq=%s exhausted %s attempts -> DLQ", seq, CONFIG.max_attempts)
            try:
                q.dead_letter(raw)
            except QueueUnavailable:
                pass
            self.dlq += 1
            self._bump_metric("dlq_total", 1)
            try:
                with db.transaction() as conn:
                    conn.execute(
                        "UPDATE request_log SET status='failed', failed_at=now(), "
                        "reason='WORKER_ERROR', attempts=%s WHERE seq=%s AND status='queued'",
                        (attempts, seq),
                    )
            except Exception:  # noqa: BLE001
                log.exception("mark seq=%s failed also failed", seq)
            with self._retry_lock:
                self._retry_attempts.pop(seq, None)
        else:
            log.warning("seq=%s attempt %s failed, requeue", seq, attempts)
            try:
                q.requeue(raw)
            except QueueUnavailable:
                pass
            time.sleep(min(0.5 * attempts, 3.0))

    def _poison(self, q: MessageQueue, raw: str) -> None:
        try:
            q.remove_exact(raw)
            q.dead_letter(raw)
            self.dlq += 1
        except QueueUnavailable:
            pass

    def _bump_metric(self, key: str, delta: int) -> None:
        try:
            with db.transaction() as conn:
                conn.execute(
                    "INSERT INTO app_metrics(k,v) VALUES (%s,%s) "
                    "ON CONFLICT (k) DO UPDATE SET v = app_metrics.v + EXCLUDED.v",
                    (key, delta),
                )
        except Exception:  # noqa: BLE001
            pass

    # ================================================================== accelerated
    def tick_accel(self) -> bool:
        # 低频清扫：移除已终态/重复的队列消息，保证 Redis 积压最终归零、切流判定不受重复载荷影响
        now = time.time()
        if now - self._last_sweep >= max(0.2, CONFIG.accel_sweep_interval):
            self._last_sweep = now
            try:
                self._sweep_stale()
            except Exception:  # noqa: BLE001
                log.exception("accel stale sweep failed")
            try:
                self._repair_orphan_enqueues()
            except Exception:  # noqa: BLE001
                log.exception("accel orphan enqueue repair failed")

        batch_n = max(1, int(CONFIG.accel_batch))
        # 权威闸门：取每个空间最小的至多 batch_n 笔 queued 流水（不过滤 enqueued_at——
        # 若空间队首是“已落库未入队”的在途行（崩溃/补投窗口），必须整体等待，
        # 绝不能让更高 seq 越过它，与原模式 DB 闸门语义一致）。
        rows = db.fetch_all(
            """
            SELECT space_id, seq, request_no, queue_name, queue_payload,
                   enqueued_at, session_id, action, amount
            FROM (
                SELECT r.*, ROW_NUMBER() OVER (PARTITION BY space_id ORDER BY seq) AS rn
                FROM request_log r
                WHERE r.status = 'queued'
            ) t
            WHERE rn <= %s
            ORDER BY space_id, seq
            """,
            (batch_n,),
        )
        if not rows:
            return False

        groups: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            groups.setdefault(r["space_id"], []).append(r)

        # TOCTOU 防护：闸门查询是本周期开始时的快照，而调度器逐空间认领需要时间；
        # 期间某空间的上一批可能已提交（行变终态、active 已释放）。认领前再取一次
        # 最新状态，丢弃已终态的陈旧组，杜绝把同一批消息二次派发。
        fresh_status = self._seq_status_map([int(r["seq"]) for r in rows])

        pool = self._ensure_pool()
        claimed_any = False
        for space, group in groups.items():
            # 队首尚未入队（受理事务后 RPUSH 前的极短窗口，或崩溃遗留待补投）：
            # 本轮不派发该空间，由受理重试/孤儿补投恢复后再按序推进。
            if group[0].get("enqueued_at") is None:
                continue
            seqs = [int(r["seq"]) for r in group]
            with self._active_lock:
                overlap = [s for s in seqs if s in self._active_seqs]
                if overlap:
                    # 该空间已有一批在途入账（DB 行仍 queued），等其提交后再取下一批——
                    # 这是同空间严格按流水号推进的关键。
                    _dbg(f"skip-active space={space} overlap={overlap} group={seqs}")
                    continue
            # 新鲜状态守卫：快照之后已终态的 seq 不再认领
            live_group = [r for r in group
                          if fresh_status.get(int(r["seq"])) == "queued"]
            if not live_group:
                _dbg(f"skip-stale space={space} group={seqs} "
                     f"status={[fresh_status.get(s) for s in seqs]}")
                continue

            claims: list[tuple[int, str, MessageQueue, str, dict[str, Any]]] = []
            for r in live_group:  # group 已按 seq 升序
                if r.get("enqueued_at") is None:
                    # 遇到尚未入队的行（受理提交后的毫秒窗口或崩溃遗留）即停止本空间本组：
                    # 其后更高 seq 一律不派发，杜绝越过未入队低号流水。
                    break
                seq = int(r["seq"])
                qname = r["queue_name"]
                q = self.queues.get(qname)
                if q is None:
                    continue
                env = {
                    "seq": seq,
                    "request_no": r["request_no"],
                    "space_id": r["space_id"],
                    "session_id": r["session_id"],
                    "action": r["action"],
                    "amount": int(r["amount"] or 0),
                }
                t_claim = time.perf_counter()
                raw = self._claim_target(q, seq, r.get("queue_payload"))
                TIMING.record(STAGE_FETCH, (time.perf_counter() - t_claim) * 1000.0)
                if raw is None:
                    # 精确认领未命中：消息已被本引擎上一批认领（inflight/已 ack）或不存在；
                    # 不做补投（补投会制造重复副本），下一轮新鲜闸门会推进到后续流水。
                    _dbg(f"claim-miss-skip seq={seq} q={qname}")
                    continue
                claims.append((seq, qname, q, raw, env))

            if not claims:
                continue

            with self._active_lock:
                self._active_seqs.update(c[0] for c in claims)
            claimed_any = True
            self.accel_claimed += len(claims)
            self.accel_batches += 1
            _dbg(f"dispatch batch#{self.accel_batches} space={space} seqs={[c[0] for c in claims]} "
                 f"repairs_so_far={self.claim_repairs} active_size={len(self._active_seqs)}")
            pool.submit(self._run_accel_batch, space, claims)
        return claimed_any

    def _claim_target(self, q: MessageQueue, seq: int, payload: str | None) -> str | None:
        """把指定 seq 的消息从 pending 精确认领至 inflight，返回队列中的原始载荷。

        新受理的行都带逐字节 queue_payload，LREM 精确匹配是权威认领：命中即移入
        inflight；未命中说明该消息已被本引擎上一批认领（在 inflight/已 ack）或队列中
        确无此消息，返回 None 由调度器下轮按新鲜闸门推进。此处绝不补投，以免制造重复
        队列副本（重复投递虽幂等，但会放大扫描与入账开销）。
        仅对升级前无 queue_payload 的遗留行退化为按 seq 全量扫描定位。
        """
        try:
            if payload:
                removed = q.remove_exact(payload)
                if removed != 0:
                    q.push_inflight(payload)
                    return payload
                return None
            # 无持久化载荷（旧版本遗留行）：全量扫描定位
            raw = self._scan_raw_for_seq(q, seq)
            if raw is None:
                return None
            if q.remove_exact(raw) == 0:
                return None
            q.push_inflight(raw)
            return raw
        except QueueUnavailable as e:
            if q.name not in self._queue_down_logged:
                self._queue_down_logged.add(q.name)
                log.warning("queue %s unavailable during accel claim seq=%s: %s",
                             q.name, seq, e)
            return None

    def _scan_raw_for_seq(self, q: MessageQueue, seq: int) -> str | None:
        try:
            raws = q.peek_all()
        except QueueUnavailable:
            return None
        for raw in raws:
            try:
                env = decode_envelope(raw)
            except (json.JSONDecodeError, ValueError):
                continue
            if int(env.get("seq", -1)) == seq:
                return raw
        return None

    def _sweep_stale(self) -> int:
        removed_total = 0
        for name, q in self.queues.items():
            try:
                raws = q.peek_all()
            except QueueUnavailable:
                continue
            if not raws:
                continue
            decoded: list[tuple[str, dict[str, Any]]] = []
            seqs: list[int] = []
            for raw in raws:
                try:
                    env = decode_envelope(raw)
                    decoded.append((raw, env))
                    seqs.append(int(env["seq"]))
                except (json.JSONDecodeError, ValueError):
                    self._poison(q, raw)
            if not decoded:
                continue
            status_map = self._seq_status_map(seqs)
            for raw, env in decoded:
                seq = int(env["seq"])
                st = status_map.get(seq)
                if st in ("accepted", "rejected", "failed") or st is None:
                    try:
                        if q.remove_exact(raw) == 1:
                            removed_total += 1
                            self.duplicates += 1
                            self.swept_stale += 1
                    except QueueUnavailable:
                        pass
        if removed_total:
            log.info("accel sweep removed %s terminal/stale queue messages", removed_total)
        return removed_total

    def _repair_orphan_enqueues(self) -> int:
        """补投“已落库但 enqueued_at 仍为 NULL”超过 2s 的流水（崩溃/入队失败遗留）。

        正常受理的提交后入队窗口只有毫秒级且持 submit_lock；超过 2s 说明进程可能在
        “提交后、RPUSH/标记前”崩溃，或 RPUSH 失败后客户端尚未重试。这里用持久化的
        queue_payload 直接补投并标记 enqueued_at；入账幂等，即使与客户端重试重复也会
        被终态清扫/状态检查去重。
        """
        orphans = db.fetch_all(
            "SELECT seq, queue_name, queue_payload FROM request_log "
            "WHERE status='queued' AND enqueued_at IS NULL AND queue_payload IS NOT NULL "
            "AND created_at < now() - interval '2 seconds' LIMIT 100"
        )
        repaired = 0
        for r in orphans:
            q = self.queues.get(r["queue_name"])
            if q is None:
                continue
            try:
                q.rpush(r["queue_payload"])
                with db.transaction() as conn:
                    conn.execute(
                        "UPDATE request_log SET enqueued_at=now() "
                        "WHERE seq=%s AND enqueued_at IS NULL", (int(r["seq"]),)
                    )
                repaired += 1
                self.claim_repairs += 1
            except QueueUnavailable:
                continue
            except Exception:  # noqa: BLE001
                log.exception("repair orphan seq=%s failed", r["seq"])
        if repaired:
            log.warning("accel repaired %s orphan (committed-but-not-enqueued) messages", repaired)
        return repaired

    def _run_accel_batch(self, space: str,
                         claims: list[tuple[int, str, MessageQueue, str, dict[str, Any]]]) -> None:
        """线程池任务：一个 DB 事务内按 seq 顺序入账同空间一批，成功后逐条 ack。"""
        try:
            t_led = time.perf_counter()
            try:
                with db.transaction() as conn:
                    outcomes = [accounting.apply_envelope(conn, env)
                                for _, _, _, _, env in claims]
                ledger_ms = (time.perf_counter() - t_led) * 1000.0
                per_msg = ledger_ms / max(1, len(claims))
                for _ in claims:
                    TIMING.record(STAGE_LEDGER, per_msg)
                for seq, _qname, q, raw, _env in claims:
                    try:
                        q.ack_inflight(raw)
                    except QueueUnavailable as e:
                        log.warning("ack seq=%s from %s failed: %s", seq, _qname, e)
            except Exception as e:  # noqa: BLE001
                log.exception("accel batch space=%s (%s msgs) tx failed: %s",
                              space, len(claims), e)
                self.errors += 1
                for seq, _qname, q, raw, _env in claims:
                    self._handle_failure(seq, q, raw)
                return

            decided = 0
            for (seq, _qname, _q, _raw, _env), outcome in zip(claims, outcomes):
                decision = self._record_outcome(seq, outcome)
                if decision in ("accepted", "rejected"):
                    decided += 1
            if decided:
                # 整批只做一次 app_metrics 持久化累加（权威计数仍以 request_log 聚合为准）
                self._bump_metric("messages_applied", decided)
        except Exception as e:  # noqa: BLE001
            log.exception("accel batch job unexpected error space=%s: %s", space, e)
            self.errors += 1
        finally:
            with self._active_lock:
                for seq, *_rest in claims:
                    self._active_seqs.discard(seq)
            self.wake.set()


def start_worker(queues: dict[str, MessageQueue]) -> Worker:
    worker = Worker(queues)
    worker.start()
    return worker
