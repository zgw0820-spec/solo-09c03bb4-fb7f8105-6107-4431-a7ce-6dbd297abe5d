"""入账 Worker：单线程有序调度器。

每个调度周期：
  1. 扫描 old/new 两个队列的全部待处理消息；
  2. 批量查询 request_log 状态与每个空间的最小 queued seq（顺序闸门）；
  3. 已终态的重复投递直接丢弃；对 queued 消息，仅当它是其所在空间当前最小
     未处理流水时才可入账；在所有“可入账”候选中取 seq 最小者执行；
  4. 精确摘除消息 -> 置 inflight -> 在一个 DB 事务内 apply_envelope -> ack。

这样无论两个队列各自的入队顺序如何、切流如何交替，同一空间永远按 seq 入账；
新队列的高 seq 消息会在旧队列同空间低 seq 积压之前一直等待闸门放行，
从根本上避免“新队列抢入导致核销误拒/额度泄漏”。
"""
from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any

from . import accounting, db
from .config import CONFIG
from .queue import MessageQueue, QueueUnavailable, decode_envelope

log = logging.getLogger("quota.worker")


class Worker:
    def __init__(self, queues: dict[str, MessageQueue]):
        self.queues = queues
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.submit_lock = threading.Lock()  # 串行化“分配 seq -> 入队”，保证入队顺序与 seq 一致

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
        self._queue_down_logged: set[str] = set()

    def start(self) -> None:
        self.recover_inflight()
        self.thread = threading.Thread(target=self.run, name="quota-worker", daemon=True)
        self.thread.start()
        log.info("worker thread started")

    def stop(self) -> None:
        self.stop_event.set()

    def recover_inflight(self) -> None:
        """进程/容器重启后，把遗留 inflight 消息放回 pending 重新调度（入账幂等）。"""
        for name, q in self.queues.items():
            try:
                n = q.recover_inflight()
                if n:
                    log.warning("recovered %s inflight messages from queue %s", n, name)
            except QueueUnavailable as e:
                log.warning("recover inflight for %s failed: %s", name, e)

    # ------------------------------------------------------------------ loop
    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                progressed = self.tick()
            except Exception as e:  # noqa: BLE001
                self.errors += 1
                log.exception("worker tick error: %s", e)
                self.stop_event.wait(0.2)
                continue
            if not progressed:
                self.stop_event.wait(CONFIG.worker_poll_interval)

    def tick(self) -> bool:
        # 1) 扫描两队列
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
        # 精确认领：从 pending 删除并放入 inflight
        removed = q.remove_exact(raw)
        if removed == 0:
            # 已被别的路径处理（单 worker 下极少），重新扫描
            return False
        q.push_inflight(raw)

        try:
            with db.transaction() as conn:
                outcome = accounting.apply_envelope(conn, env)
            # 事务已提交 → 确认
            q.ack_inflight(raw)
        except Exception as e:  # noqa: BLE001
            self.errors += 1
            log.exception("apply seq=%s from %s failed: %s", seq, qname, e)
            self._handle_failure(seq, q, raw)
            return True

        self.applied += 1
        self.last_seq = seq
        self.last_processed_at = time.time()
        self._retry_attempts.pop(seq, None)
        if outcome.get("skipped"):
            self.duplicates += 1
        elif outcome.get("decision") == "accepted":
            self.accepted += 1
            self._bump_metric("messages_applied", 1)
        elif outcome.get("decision") == "rejected":
            self.rejected += 1
            self._bump_metric("messages_applied", 1)
        if CONFIG.worker_message_delay_ms > 0:
            time.sleep(CONFIG.worker_message_delay_ms / 1000.0)
        return True

    def _handle_failure(self, seq: int, q: MessageQueue, raw: str) -> None:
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


def start_worker(queues: dict[str, MessageQueue]) -> Worker:
    worker = Worker(queues)
    worker.start()
    return worker
