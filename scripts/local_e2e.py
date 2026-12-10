#!/usr/bin/env python3
"""本地全链路验证（无需 Docker）：
  内嵌 PostgreSQL 16（pgserver）+ 两个真实 redis-server（本机解压的 deb 二进制）
  + 直接启动 quota 服务进程（RESP 直连真实 Redis）
  + 运行 clients/scenario.py 端到端验收
  + 运行 clients/client.py 短时并发浸泡
  + 最终状态断言。

用法：/workspace/.venv/bin/python -I /workspace/scripts/local_e2e.py
（-I 隔离环境，避免当前目录 planted 模块干扰；脚本内用绝对路径。）
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path("/workspace")
VENV_PY = os.environ.get("VENV_PY", "/workspace/.venv/bin/python")
# 优先用环境变量/系统 redis，其次用本机解压的 deb 二进制（开发沙箱）
REDIS_BIN = os.environ.get(
    "REDIS_SERVER_BIN",
    "/tmp/redis-local/usr/bin/redis-server"
    if Path("/tmp/redis-local/usr/bin/redis-server").exists()
    else (shutil.which("redis-server") or "redis-server"),
)
REDIS_LIB = "/tmp/redis-local/usr/lib/x86_64-linux-gnu"
SQL_DIR = ROOT / "db" / "init"
APP_PORT = 18080
OLD_PORT = 16379
NEW_PORT = 16380

procs: list[subprocess.Popen] = []
pg = None


def log(msg: str) -> None:
    print(f"[e2e] {msg}", flush=True)


def wait_port(port: int, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"port {port} not open")


def start_redis(name: str, port: int) -> subprocess.Popen:
    run_dir = Path(tempfile.mkdtemp(prefix=f"redis-{name}-"))
    log_dir = run_dir / "logs"
    log_dir.mkdir(exist_ok=True)
    log_path = log_dir / "redis.log"
    env = dict(os.environ)
    if Path(REDIS_LIB).exists():
        env["LD_LIBRARY_PATH"] = REDIS_LIB
    cmd = [
        REDIS_BIN, "--port", str(port), "--bind", "127.0.0.1",
        "--dir", str(run_dir), "--save", "", "--appendonly", "no",
        "--daemonize", "no", "--loglevel", "notice",
    ]
    f = open(log_path, "wb")
    p = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, env=env,
                         preexec_fn=os.setsid)
    procs.append(p)
    wait_port(port)
    # RESP PING 验证
    time.sleep(0.3)
    s = socket.create_connection(("127.0.0.1", port), timeout=3)
    s.sendall(b"*1\r\n$4\r\nPING\r\n")
    reply = s.recv(64)
    s.close()
    assert reply.startswith(b"+PONG"), f"redis {name} bad reply: {reply!r}"
    log(f"redis {name} on {port} ready ({reply.strip().decode()}) log={log_path}")
    return p


def start_postgres_and_seed() -> str:
    import pgserver
    import psycopg

    data_dir = tempfile.mkdtemp(prefix="quota-pg-")
    global pg
    pg = pgserver.get_server(data_dir, cleanup_mode=None)
    uri = pg.get_uri()
    log(f"embedded postgres: {uri}")
    # 创建 quota 数据库
    with psycopg.connect(uri, autocommit=True) as c:
        c.execute("DROP DATABASE IF EXISTS quota")
        c.execute("CREATE DATABASE quota")
    # 连接 quota 并执行初始化 SQL
    quota_uri = uri.replace("/postgres?", "/quota?")
    with psycopg.connect(quota_uri, autocommit=True) as c:
        for sql_file in sorted(SQL_DIR.glob("*.sql")):
            sql = sql_file.read_text(encoding="utf-8")
            log(f"applying {sql_file.name} ({len(sql)} bytes)")
            c.execute(sql)
        n = c.execute("SELECT count(*) FROM request_log").fetchone()[0]
        spaces = c.execute("SELECT count(*) FROM space_quota").fetchone()[0]
        seq = c.execute("SELECT last_value FROM request_seq").fetchone()[0]
        log(f"seeded: request_log={n} spaces={spaces} request_seq.last_value={seq}")
        assert n == 36 and spaces == 7 and seq == 100
    return quota_uri


def start_app(db_url: str) -> subprocess.Popen:
    env = dict(os.environ)
    env.update({
        "DATABASE_URL": db_url,
        "MQ_OLD_HOST": "127.0.0.1", "MQ_OLD_PORT": str(OLD_PORT),
        "MQ_NEW_HOST": "127.0.0.1", "MQ_NEW_PORT": str(NEW_PORT),
        "MQ_OLD_CONTAINER": "quota-mq-old", "MQ_NEW_CONTAINER": "quota-mq-new",
        "QUEUE_BACKEND": "redis",
        "HTTP_HOST": "127.0.0.1", "HTTP_PORT": str(APP_PORT),
        "DOCKER_SOCK": "/nonexistent/docker.sock",
        "PYTHONPATH": "/workspace/quota",
        "WORKER_POLL_INTERVAL": "0.02",
        "WORKER_MESSAGE_DELAY_MS": "8",
        "MONITOR_INTERVAL": "0.2",
        "RECONCILE_INTERVAL": "2",
    })
    log_path = Path("/tmp/quota-app.log")
    f = open(log_path, "wb")
    p = subprocess.Popen([VENV_PY, "-m", "quota.main"], cwd="/workspace/quota",
                         stdout=f, stderr=subprocess.STDOUT, env=env,
                         preexec_fn=os.setsid)
    procs.append(p)
    deadline = time.time() + 60
    while time.time() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"app exited early code={p.returncode}; see {log_path}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{APP_PORT}/api/health", timeout=2) as r:
                if r.status == 200:
                    log(f"quota app healthy on {APP_PORT}; log={log_path}")
                    return p
        except Exception:
            time.sleep(0.5)
    raise RuntimeError(f"app not healthy; see {log_path}")


def run_scenario() -> int:
    env = dict(os.environ, QUOTA_URL=f"http://127.0.0.1:{APP_PORT}",
               SCENARIO_TIMEOUT="240", SCENARIO_BATCH="700")
    log("running clients/scenario.py …")
    p = subprocess.run([VENV_PY, "-I", "/workspace/clients/scenario.py"],
                       env=env, cwd="/workspace/clients")
    return p.returncode


def run_soak(seconds: float = 25.0) -> int:
    env = dict(os.environ, QUOTA_URL=f"http://127.0.0.1:{APP_PORT}",
               LOAD_SECONDS=str(int(seconds)), CLIENT_THREADS="6",
               ROUND_INTERVAL="0.05", BURST_EVERY="8", BURST_SIZE="150")
    log(f"running client.py soak for {seconds}s …")
    p = subprocess.run([VENV_PY, "-I", "/workspace/clients/client.py"],
                       env=env, cwd="/workspace/clients")
    return p.returncode


def final_assertions() -> None:
    with urllib.request.urlopen(f"http://127.0.0.1:{APP_PORT}/api/state", timeout=10) as r:
        s = json.loads(r.read())
    log("final state summary:")
    log(f"  state={s['migration_state']} current={s['current_queue']}")
    log(f"  counters={json.dumps(s['counters'], ensure_ascii=False)}")
    # 以实时对账（单一 REPEATABLE READ 快照）为准，而非可能滞后的周期快照
    req = urllib.request.Request(f"http://127.0.0.1:{APP_PORT}/api/reconcile",
                                 data=b"{}", headers={"Content-Type": "application/json"},
                                 method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        rec = json.loads(r.read())["reconcile"]
    log(f"  fresh reconcile ok={rec['ok']} diff={rec['diff']} events={rec.get('replayed_events')}")
    for name in ("old", "new"):
        q = s["queues"][name]
        log(f"  queue {name}: backlog={q['backlog']} pending={q['pending']} "
            f"inflight={q['inflight']} dlq={q['dlq']} reg={q['registry_status']} ping={q['ping']}")
    assert rec["ok"] and rec["diff"] == 0, f"fresh reconcile mismatch: {rec.get('mismatches')}"
    assert s["counters"]["failed"] == 0, "db failed > 0"
    assert s["counters"]["worker_dlq"] == 0, "dlq > 0"
    assert s["queues"]["old"]["backlog"] == 0 and s["queues"]["new"]["backlog"] == 0
    # 网页
    with urllib.request.urlopen(f"http://127.0.0.1:{APP_PORT}/", timeout=10) as r:
        page = r.read().decode()
    assert "队列切流控制台" in page
    # 别名路由/字段兼容性冒烟
    with urllib.request.urlopen(f"http://127.0.0.1:{APP_PORT}/api/status", timeout=10) as r:
        assert json.loads(r.read())["migration_state"]
    alias_body = json.dumps({"space": "space-scenario", "session": f"alias-{time.time_ns()}",
                             "type": "预占", "value": "42", "reqId": f"ALIAS-{time.time_ns()}"}).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{APP_PORT}/api/requests", data=alias_body,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        ar = json.loads(r.read())
    assert ar["ok"] and ar["seq"] > 36 and ar["queue_name"] in ("old", "new"), ar
    log(f"alias compatibility smoke ok: seq={ar['seq']} queue={ar['queue_name']}")
    log("final assertions PASSED")


def teardown() -> None:
    log("tearing down processes …")
    for p in reversed(procs):
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:
            try:
                p.terminate()
            except Exception:
                pass
    time.sleep(1)
    for p in procs:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception:
            pass
    if pg is not None:
        try:
            pg.cleanup()
        except Exception as e:  # noqa: BLE001
            log(f"pg cleanup: {e}")


def main() -> int:
    try:
        start_redis("old", OLD_PORT)
        start_redis("new", NEW_PORT)
        db_url = start_postgres_and_seed()
        start_app(db_url)
        rc = run_scenario()
        if rc != 0:
            log("SCENARIO FAILED")
            return rc
        rc_soak = run_soak()
        if rc_soak != 0:
            log("SOAK CLIENT RETURNED NONZERO (idempotency mismatch)")
            return rc_soak
        # 浸泡后等待排空并再对账（延时 worker 吞吐约 100/s，预留充足时间）
        deadline = time.time() + 240
        drained = False
        while time.time() < deadline:
            with urllib.request.urlopen(f"http://127.0.0.1:{APP_PORT}/api/state", timeout=5) as r:
                s = json.loads(r.read())
            if s["counters"]["queued"] == 0 and s["queues"]["old"]["backlog"] == 0 \
                    and s["queues"]["new"]["backlog"] == 0:
                drained = True
                break
            time.sleep(1)
        log(f"post-soak drain complete={drained}")
        final_assertions()
        log("LOCAL E2E ALL GREEN")
        return 0
    except Exception as e:  # noqa: BLE001
        log(f"E2E ERROR: {type(e).__name__}: {e}")
        return 2
    finally:
        teardown()


if __name__ == "__main__":
    raise SystemExit(main())
