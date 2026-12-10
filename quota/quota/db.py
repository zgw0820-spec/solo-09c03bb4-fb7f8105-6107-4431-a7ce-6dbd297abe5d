"""PostgreSQL 访问层：每线程一个连接（psycopg3 连接不可跨线程共享）。

连接默认 autocommit（只读查询每次看到最新已提交数据）；需要原子性的写路径
统一使用 `with db.transaction()` 显式事务。只读辅助查询在连接失效时自动
重建并重试一次，以容忍数据库容器初始化重启等短暂抖动。
"""
from __future__ import annotations

import threading
import time
from typing import Any

import psycopg
from psycopg.rows import dict_row

from .config import CONFIG

_tls = threading.local()


def get_conn() -> psycopg.Connection:
    conn = getattr(_tls, "conn", None)
    if conn is None or getattr(conn, "closed", False):
        conn = psycopg.connect(
            CONFIG.database_url,
            row_factory=dict_row,
            connect_timeout=10,
            autocommit=True,
            application_name="quota-cutover",
        )
        _tls.conn = conn
    return conn


def reset_conn() -> None:
    conn = getattr(_tls, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
    _tls.conn = None


class transaction:
    """简单事务上下文：正常退出提交，异常回滚并丢弃可能损坏的连接。"""

    def __enter__(self) -> psycopg.Connection:
        self.conn = get_conn()
        self._tx = self.conn.transaction()
        self._tx.__enter__()
        return self.conn

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            if exc_type is None:
                self._tx.__exit__(None, None, None)
            else:
                self._tx.__exit__(exc_type, exc, tb)
        except Exception:
            reset_conn()
            raise
        if exc_type is not None:
            # 业务异常已回滚；连接通常仍可复用，但若事务因连接错误失败则重建
            if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
                reset_conn()
        return False


def _read_with_retry(kind: str, sql: str, params: Any) -> Any:
    try:
        conn = get_conn()
        cur = conn.execute(sql, params)
        if kind == "one":
            return cur.fetchone()
        return cur.fetchall()
    except (psycopg.OperationalError, psycopg.InterfaceError) as e:
        reset_conn()
        # 重试一次
        conn = get_conn()
        try:
            cur = conn.execute(sql, params)
            if kind == "one":
                return cur.fetchone()
            return cur.fetchall()
        except Exception:
            raise
    except Exception:
        raise


def fetch_one(sql: str, params: Any = None) -> dict | None:
    return _read_with_retry("one", sql, params)


def fetch_all(sql: str, params: Any = None) -> list[dict]:
    return _read_with_retry("all", sql, params)


def wait_for_database(timeout_s: float = 90.0) -> None:
    """等待数据库可连且初始化 SQL（schema + 种子）已就绪。"""
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            row = fetch_one(
                "SELECT to_regclass('public.request_log') AS t, "
                "(SELECT count(*) FROM routing) AS routing_rows"
            )
            if row and row["t"] is not None and int(row["routing_rows"]) >= 1:
                # 再确认种子流水已加载（序列校准完成）
                seeded = fetch_one("SELECT count(*) AS c FROM request_log")
                if seeded and int(seeded["c"]) >= 36:
                    return
        except Exception as e:  # noqa: BLE001
            last_err = e
            reset_conn()
        time.sleep(1.0)
    raise RuntimeError(f"database/schema not ready: {last_err}")


def ensure_schema() -> None:
    """对已存在的数据卷做幂等的轻量 schema 升级（全新库已由 init SQL 建齐）。

    新增 queue_payload（加速调度器精确认领所需的原始信封）与顺序闸门部分索引。
    所有语句均 IF NOT EXISTS / ADD COLUMN IF NOT EXISTS，可重复执行。
    """
    statements = [
        "ALTER TABLE request_log ADD COLUMN IF NOT EXISTS queue_payload TEXT",
        "CREATE INDEX IF NOT EXISTS idx_request_log_space_queued "
        "ON request_log (space_id, seq) WHERE status = 'queued'",
        "CREATE INDEX IF NOT EXISTS idx_request_log_queued_created "
        "ON request_log (created_at) WHERE status = 'queued'",
    ]
    with transaction() as conn:
        for sql in statements:
            conn.execute(sql)
