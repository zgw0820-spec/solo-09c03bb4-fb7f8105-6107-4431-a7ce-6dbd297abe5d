-- 预置配额、历史流水与历史会话。
-- 历史流水 seq=1..36（均已按序入账），request_seq 起点为 100，
-- 因此服务上线后分配的新流水号从 101 开始，严格高于历史且无碰撞。
-- 余额由下面的聚合 UPDATE 按流水重算，保证与流水完全一致。

-- 1) 预置空间配额（余额先置 0，随后由历史流水重算）
INSERT INTO space_quota (space_id, quota_limit, used_amount, reserved_amount) VALUES
    ('space-alpha',   10000, 0, 0),
    ('space-beta',     5000, 0, 0),
    ('space-gamma',   20000, 0, 0),
    ('space-delta',    1000, 0, 0),
    ('space-epsilon',  8000, 0, 0),
    ('space-zeta',    50000, 0, 0),
    ('space-scenario', 1000000, 0, 0);  -- 内置验收脚本专用空间，常驻负载不使用

-- 2) 历史流水（含成功与业务拒绝；拒绝行不改变额度）
INSERT INTO request_log
    (seq, request_no, space_id, session_id, action, amount, lock_amount, queue_name, status, reason, result_json, processed_at)
VALUES
    -- alpha：limit 10000
    (1,  'HIST-001', 'space-alpha',   'sess-a1', 'reserve',  2000, NULL, 'old', 'accepted', NULL,
        '{"reserved":2000,"available_after":8000}'::jsonb, now() - interval '30 days'),
    (2,  'HIST-002', 'space-alpha',   'sess-a1', 'writeoff', 1500, 2000, 'old', 'accepted', NULL,
        '{"reserved":2000,"actual":1500,"refunded":500}'::jsonb, now() - interval '29 days'),
    (3,  'HIST-003', 'space-alpha',   'sess-a2', 'reserve',  3000, NULL, 'old', 'accepted', NULL,
        '{"reserved":3000}'::jsonb, now() - interval '28 days'),
    (4,  'HIST-004', 'space-alpha',   'sess-a2', 'release',     0, 3000, 'old', 'accepted', NULL,
        '{"released":3000}'::jsonb, now() - interval '28 days'),
    (5,  'HIST-005', 'space-alpha',   'sess-a3', 'reserve',  4000, NULL, 'old', 'accepted', NULL,
        '{"reserved":4000}'::jsonb, now() - interval '27 days'),
    (6,  'HIST-006', 'space-alpha',   'sess-a4', 'reserve',  2500, NULL, 'old', 'accepted', NULL,
        '{"reserved":2500}'::jsonb, now() - interval '26 days'),
    (7,  'HIST-007', 'space-alpha',   'sess-a5', 'reserve',  3000, NULL, 'old', 'rejected', 'QUOTA_EXCEEDED',
        '{"limit":10000,"used":1500,"reserved":6500,"need":3000,"available":2000}'::jsonb, now() - interval '25 days'),
    (8,  'HIST-008', 'space-alpha',   'sess-a6', 'writeoff', 500, NULL, 'old', 'rejected', 'SESSION_NOT_RESERVED',
        '{"actual":500}'::jsonb, now() - interval '24 days'),
    (9,  'HIST-009', 'space-alpha',   'sess-a3', 'writeoff', 4100, 4000, 'old', 'rejected', 'WRITEOFF_EXCEEDS_RESERVATION',
        '{"reserved":4000,"actual":4100}'::jsonb, now() - interval '23 days'),
    -- beta：limit 5000
    (10, 'HIST-010', 'space-beta',    'sess-b1', 'reserve',  1000, NULL, 'old', 'accepted', NULL,
        '{"reserved":1000}'::jsonb, now() - interval '22 days'),
    (11, 'HIST-011', 'space-beta',    'sess-b1', 'writeoff', 1000, 1000, 'old', 'accepted', NULL,
        '{"reserved":1000,"actual":1000,"refunded":0}'::jsonb, now() - interval '21 days'),
    (12, 'HIST-012', 'space-beta',    'sess-b2', 'reserve',  4000, NULL, 'old', 'accepted', NULL,
        '{"reserved":4000}'::jsonb, now() - interval '20 days'),
    (13, 'HIST-013', 'space-beta',    'sess-b3', 'reserve',   100, NULL, 'old', 'rejected', 'QUOTA_EXCEEDED',
        '{"limit":5000,"used":1000,"reserved":4000,"need":100,"available":0}'::jsonb, now() - interval '19 days'),
    (14, 'HIST-014', 'space-beta',    'sess-b2', 'writeoff', 3500, 4000, 'old', 'accepted', NULL,
        '{"reserved":4000,"actual":3500,"refunded":500}'::jsonb, now() - interval '18 days'),
    (15, 'HIST-015', 'space-beta',    'sess-b2', 'writeoff',  100, NULL, 'old', 'rejected', 'SESSION_NOT_RESERVED',
        '{"actual":100}'::jsonb, now() - interval '17 days'),
    -- gamma：limit 20000
    (16, 'HIST-016', 'space-gamma',   'sess-g1', 'reserve',  5000, NULL, 'old', 'accepted', NULL,
        '{"reserved":5000}'::jsonb, now() - interval '16 days'),
    (17, 'HIST-017', 'space-gamma',   'sess-g1', 'writeoff', 5000, 5000, 'old', 'accepted', NULL,
        '{"reserved":5000,"actual":5000,"refunded":0}'::jsonb, now() - interval '15 days'),
    (18, 'HIST-018', 'space-gamma',   'sess-g2', 'reserve',  7000, NULL, 'old', 'accepted', NULL,
        '{"reserved":7000}'::jsonb, now() - interval '14 days'),
    (19, 'HIST-019', 'space-gamma',   'sess-g2', 'writeoff', 2000, 7000, 'old', 'accepted', NULL,
        '{"reserved":7000,"actual":2000,"refunded":5000}'::jsonb, now() - interval '13 days'),
    (20, 'HIST-020', 'space-gamma',   'sess-g3', 'reserve', 12000, NULL, 'old', 'accepted', NULL,
        '{"reserved":12000}'::jsonb, now() - interval '12 days'),
    (21, 'HIST-021', 'space-gamma',   'sess-g4', 'release',     0, NULL, 'old', 'rejected', 'SESSION_NOT_FOUND',
        '{}'::jsonb, now() - interval '11 days'),
    (22, 'HIST-022', 'space-gamma',   'sess-g3', 'release',     0, 12000, 'old', 'accepted', NULL,
        '{"released":12000}'::jsonb, now() - interval '10 days'),
    -- delta：limit 1000
    (23, 'HIST-023', 'space-delta',   'sess-d1', 'reserve',   600, NULL, 'old', 'accepted', NULL,
        '{"reserved":600}'::jsonb, now() - interval '9 days'),
    (24, 'HIST-024', 'space-delta',   'sess-d1', 'writeoff',  600,  600, 'old', 'accepted', NULL,
        '{"reserved":600,"actual":600,"refunded":0}'::jsonb, now() - interval '8 days'),
    (25, 'HIST-025', 'space-delta',   'sess-d2', 'reserve',   400, NULL, 'old', 'accepted', NULL,
        '{"reserved":400}'::jsonb, now() - interval '7 days'),
    (26, 'HIST-026', 'space-delta',   'sess-d3', 'reserve',     1, NULL, 'old', 'rejected', 'QUOTA_EXCEEDED',
        '{"limit":1000,"used":600,"reserved":400,"need":1,"available":0}'::jsonb, now() - interval '6 days'),
    (27, 'HIST-027', 'space-delta',   'sess-d2', 'release',     0,  400, 'old', 'accepted', NULL,
        '{"released":400}'::jsonb, now() - interval '5 days'),
    -- epsilon：limit 8000
    (28, 'HIST-028', 'space-epsilon', 'sess-e1', 'reserve',  2000, NULL, 'old', 'accepted', NULL,
        '{"reserved":2000}'::jsonb, now() - interval '4 days'),
    (29, 'HIST-029', 'space-epsilon', 'sess-e2', 'reserve',  2000, NULL, 'old', 'accepted', NULL,
        '{"reserved":2000}'::jsonb, now() - interval '4 days'),
    (30, 'HIST-030', 'space-epsilon', 'sess-e1', 'writeoff', 1500, 2000, 'old', 'accepted', NULL,
        '{"reserved":2000,"actual":1500,"refunded":500}'::jsonb, now() - interval '3 days'),
    (31, 'HIST-031', 'space-epsilon', 'sess-e2', 'writeoff', 2500, 2000, 'old', 'rejected', 'WRITEOFF_EXCEEDS_RESERVATION',
        '{"reserved":2000,"actual":2500}'::jsonb, now() - interval '2 days'),
    (32, 'HIST-032', 'space-epsilon', 'sess-e2', 'writeoff', 2000, 2000, 'old', 'accepted', NULL,
        '{"reserved":2000,"actual":2000,"refunded":0}'::jsonb, now() - interval '1 day'),
    -- zeta：limit 50000
    (33, 'HIST-033', 'space-zeta',    'sess-z1', 'reserve', 10000, NULL, 'old', 'accepted', NULL,
        '{"reserved":10000}'::jsonb, now() - interval '2 days'),
    (34, 'HIST-034', 'space-zeta',    'sess-z1', 'release',      0, 10000, 'old', 'accepted', NULL,
        '{"released":10000}'::jsonb, now() - interval '2 days'),
    (35, 'HIST-035', 'space-zeta',    'sess-z2', 'reserve',  8000, NULL, 'old', 'accepted', NULL,
        '{"reserved":8000}'::jsonb, now() - interval '1 day'),
    (36, 'HIST-036', 'space-zeta',    'sess-z2', 'writeoff', 7999,  8000, 'old', 'accepted', NULL,
        '{"reserved":8000,"actual":7999,"refunded":1}'::jsonb, now() - interval '12 hours');

-- 3) 历史会话终态（与上面的流水严格对应）
INSERT INTO sessions
    (session_id, space_id, status, reserved_amount, used_amount, remaining_amount, reserve_seq, settle_seq, created_at, closed_at)
VALUES
    ('sess-a1', 'space-alpha',   'written_off', 2000, 1500,    0, 1,  2, now() - interval '30 days', now() - interval '29 days'),
    ('sess-a2', 'space-alpha',   'released',    3000,    0,    0, 3,  4, now() - interval '28 days', now() - interval '28 days'),
    ('sess-a3', 'space-alpha',   'reserved',    4000,    0, 4000, 5, NULL, now() - interval '27 days', NULL),
    ('sess-a4', 'space-alpha',   'reserved',    2500,    0, 2500, 6, NULL, now() - interval '26 days', NULL),
    ('sess-b1', 'space-beta',    'written_off', 1000, 1000,    0, 10, 11, now() - interval '22 days', now() - interval '21 days'),
    ('sess-b2', 'space-beta',    'written_off', 4000, 3500,    0, 12, 14, now() - interval '20 days', now() - interval '18 days'),
    ('sess-g1', 'space-gamma',   'written_off', 5000, 5000,    0, 16, 17, now() - interval '16 days', now() - interval '15 days'),
    ('sess-g2', 'space-gamma',   'written_off', 7000, 2000,    0, 18, 19, now() - interval '14 days', now() - interval '13 days'),
    ('sess-g3', 'space-gamma',   'released',   12000,    0,    0, 20, 22, now() - interval '12 days', now() - interval '10 days'),
    ('sess-d1', 'space-delta',   'written_off',  600,  600,    0, 23, 24, now() - interval '9 days',  now() - interval '8 days'),
    ('sess-d2', 'space-delta',   'released',     400,    0,    0, 25, 27, now() - interval '7 days',  now() - interval '5 days'),
    ('sess-e1', 'space-epsilon', 'written_off', 2000, 1500,    0, 28, 30, now() - interval '4 days',  now() - interval '3 days'),
    ('sess-e2', 'space-epsilon', 'written_off', 2000, 2000,    0, 29, 32, now() - interval '4 days',  now() - interval '1 day'),
    ('sess-z1', 'space-zeta',    'released',   10000,    0,    0, 33, 34, now() - interval '2 days',  now() - interval '2 days'),
    ('sess-z2', 'space-zeta',    'written_off', 8000, 7999,    0, 35, 36, now() - interval '1 day',   now() - interval '12 hours');

-- 4) 按历史流水重算各空间已用/预占（与应用入账使用同一套公式）
UPDATE space_quota s
SET used_amount = calc.used_amt,
    reserved_amount = calc.reserved_amt
FROM (
    SELECT sp.space_id,
           COALESCE((SELECT SUM(r.amount) FROM request_log r
                      WHERE r.space_id = sp.space_id AND r.action = 'writeoff' AND r.status = 'accepted'), 0) AS used_amt,
           COALESCE((SELECT SUM(r.amount) FROM request_log r
                      WHERE r.space_id = sp.space_id AND r.action = 'reserve' AND r.status = 'accepted'), 0)
           - COALESCE((SELECT SUM(r.lock_amount) FROM request_log r
                      WHERE r.space_id = sp.space_id AND r.action IN ('writeoff', 'release') AND r.status = 'accepted'), 0) AS reserved_amt
    FROM space_quota sp
) calc
WHERE s.space_id = calc.space_id;

-- 5) 流水序列校准到高于历史最大 seq（36），新号从 101 开始
SELECT setval('request_seq', 100, true);

-- 6) 初始切流事件
INSERT INTO migration_events (kind, state, primary_q, drain_q, detail)
VALUES ('system_init', 'STABLE_OLD', 'old', NULL,
        '预置配额与 36 条历史流水加载完成，当前主队列为 old，新流水号自 101 起');
