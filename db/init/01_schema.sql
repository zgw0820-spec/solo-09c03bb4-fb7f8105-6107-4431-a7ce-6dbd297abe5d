-- 配额切流服务：数据库结构（PostgreSQL 16）
-- 由 docker-entrypoint-initdb.d 在首次初始化时自动执行。

-- 空间配额主表：used_amount=已用（核销实占累计），reserved_amount=预占中余量合计
CREATE TABLE IF NOT EXISTS space_quota (
    space_id         TEXT PRIMARY KEY,
    quota_limit      BIGINT NOT NULL CHECK (quota_limit >= 0),
    used_amount      BIGINT NOT NULL DEFAULT 0 CHECK (used_amount >= 0),
    reserved_amount  BIGINT NOT NULL DEFAULT 0 CHECK (reserved_amount >= 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (used_amount + reserved_amount <= quota_limit)
);

-- 全局递增流水号序列：初始值 100，历史流水使用 1..36，故新流水从 101 开始，天然高于历史且无碰撞
CREATE SEQUENCE IF NOT EXISTS request_seq START WITH 100 INCREMENT BY 1 MINVALUE 1;

-- 请求/流水主表：每个请求号唯一；seq 为全局递增整数流水号
CREATE TABLE IF NOT EXISTS request_log (
    seq            BIGINT PRIMARY KEY,
    request_no     TEXT NOT NULL UNIQUE,
    space_id       TEXT NOT NULL,
    session_id     TEXT NOT NULL,
    action         TEXT NOT NULL CHECK (action IN ('reserve', 'writeoff', 'release')),
    amount         BIGINT NOT NULL DEFAULT 0 CHECK (amount >= 0),
    -- 核销/释放时被结清的那笔预占原始额度 R（用于重算 reserved）
    lock_amount    BIGINT,
    queue_name     TEXT NOT NULL CHECK (queue_name IN ('old', 'new')),
    -- queued=已受理待入账；accepted=入账成功；rejected=业务拒绝（额度不变）；failed=系统失败进死信
    status         TEXT NOT NULL DEFAULT 'queued'
                       CHECK (status IN ('queued', 'accepted', 'rejected', 'failed')),
    reason         TEXT,
    result_json    JSONB,
    attempts       INTEGER NOT NULL DEFAULT 0,
    enqueued_at    TIMESTAMPTZ,
    -- 实际 RPUSH 到队列的原始信封（与 Redis List 中的载荷逐字节一致）；
    -- 加速调度器据此按 seq 精确认领（LREM 精确匹配），无需每轮全量扫描队列。
    queue_payload  TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at   TIMESTAMPTZ,
    failed_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_request_log_space_seq ON request_log (space_id, seq);
CREATE INDEX IF NOT EXISTS idx_request_log_status    ON request_log (status);
CREATE INDEX IF NOT EXISTS idx_request_log_queue      ON request_log (queue_name, status);
CREATE INDEX IF NOT EXISTS idx_request_log_reqno      ON request_log (request_no);
-- 顺序闸门/各空间待入账统计的专用部分索引：只覆盖仍在排队的流水
CREATE INDEX IF NOT EXISTS idx_request_log_space_queued
    ON request_log (space_id, seq) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS idx_request_log_queued_created
    ON request_log (created_at) WHERE status = 'queued';

-- 会话表：一个会话对应一次预占生命周期（reserve -> writeoff/release）
CREATE TABLE IF NOT EXISTS sessions (
    session_id        TEXT PRIMARY KEY,
    space_id          TEXT NOT NULL REFERENCES space_quota (space_id),
    status            TEXT NOT NULL CHECK (status IN ('reserved', 'written_off', 'released', 'rejected')),
    reserved_amount   BIGINT NOT NULL CHECK (reserved_amount >= 0),
    used_amount       BIGINT NOT NULL DEFAULT 0 CHECK (used_amount >= 0),
    remaining_amount  BIGINT NOT NULL DEFAULT 0 CHECK (remaining_amount >= 0),
    reserve_seq       BIGINT NOT NULL,
    settle_seq        BIGINT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at         TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_sessions_space_status ON sessions (space_id, status);

-- 切流路由状态（单行 id=1）
-- STABLE_OLD        ：当前主队列 old，无迁移
-- CUTOVER_TO_NEW    ：新请求已切到 new，old 仍在排空
-- STABLE_NEW        ：切往 new 完成，old 已排空并停止
-- ROLLBACK_TO_OLD   ：回退中，新请求回到 old，new 仍在排空
CREATE TABLE IF NOT EXISTS routing (
    id                 INTEGER PRIMARY KEY CHECK (id = 1),
    primary_queue      TEXT NOT NULL DEFAULT 'old' CHECK (primary_queue IN ('old', 'new')),
    state              TEXT NOT NULL DEFAULT 'STABLE_OLD'
                           CHECK (state IN ('STABLE_OLD', 'CUTOVER_TO_NEW', 'STABLE_NEW', 'ROLLBACK_TO_OLD')),
    drain_queue        TEXT CHECK (drain_queue IN ('old', 'new')),
    switch_started_at  TIMESTAMPTZ,
    completed_at       TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO routing (id, primary_queue, state)
VALUES (1, 'old', 'STABLE_OLD')
ON CONFLICT (id) DO NOTHING;

-- 切流事件审计
CREATE TABLE IF NOT EXISTS migration_events (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind         TEXT NOT NULL,
    state        TEXT,
    primary_q    TEXT,
    drain_q      TEXT,
    detail       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 队列登记与运行状态（应用层视角的 active/stopped/unreachable）
CREATE TABLE IF NOT EXISTS queue_registry (
    queue_name     TEXT PRIMARY KEY CHECK (queue_name IN ('old', 'new')),
    host           TEXT NOT NULL,
    port           INTEGER NOT NULL,
    container_name TEXT,
    status         TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'stopped', 'unreachable')),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO queue_registry (queue_name, host, port, container_name, status)
VALUES
    ('old', 'mq-old', 6379, 'quota-mq-old', 'active'),
    ('new', 'mq-new', 6379, 'quota-mq-new', 'active')
ON CONFLICT (queue_name) DO NOTHING;

-- 进程内计数器的持久化备份（关键指标）
CREATE TABLE IF NOT EXISTS app_metrics (
    k TEXT PRIMARY KEY,
    v BIGINT NOT NULL DEFAULT 0
);

INSERT INTO app_metrics (k, v) VALUES
    ('worker_errors', 0),
    ('messages_applied', 0),
    ('dlq_total', 0)
ON CONFLICT (k) DO NOTHING;

-- 自动更新 updated_at 的触发器
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_space_quota_updated ON space_quota;
CREATE TRIGGER trg_space_quota_updated BEFORE UPDATE ON space_quota
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_routing_updated ON routing;
CREATE TRIGGER trg_routing_updated BEFORE UPDATE ON routing
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_queue_registry_updated ON queue_registry;
CREATE TRIGGER trg_queue_registry_updated BEFORE UPDATE ON queue_registry
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
