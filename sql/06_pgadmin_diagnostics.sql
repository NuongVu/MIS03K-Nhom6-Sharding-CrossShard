-- ==============================================================================
-- Tệp: sql/06_pgadmin_diagnostics.sql
-- Mô tả: Bộ truy vấn giám sát trực tiếp trên pgAdmin 4 / DBeaver trong lúc chạy tải
--        (Dùng để trích xuất minh chứng Hình 3.1, 3.2, 3.3, 3.6, 3.7 trong Chương 3)
-- ==============================================================================

-- [Hình 3.1] Quan sát các phiên chờ khóa dòng (Lock / tuple) và idle in transaction dưới tải 2PC tài khoản nóng
SELECT
    pid,
    usename,
    state,
    wait_event_type,
    wait_event,
    pg_blocking_pids(pid) AS blocked_by,
    NOW() - query_start AS query_age,
    LEFT(query, 100) AS current_query
FROM pg_stat_activity
WHERE datname = current_database()
  AND pid <> pg_backend_pid()
ORDER BY state, query_age DESC;

-- [Hình 3.2] Quan sát các giao dịch 2PC đang nằm ở pha PREPARE chờ COMMIT PREPARED
SELECT gid, prepared, owner, database
FROM pg_prepared_xacts
ORDER BY prepared;

-- [Hình 3.3 & Hình 3.6] Thống kê lệnh chuyển tiền tháng 12/2026 theo chiến lược và trạng thái
SELECT
    tx_strategy,
    tx_state,
    COUNT(*) AS tx_count,
    SUM(amount) AS total_amount
FROM transfers_2026_12
GROUP BY tx_strategy, tx_state
ORDER BY tx_strategy, tx_state;

-- [Hình 3.7] Thống kê số lượng bút toán sổ cái theo phân vùng vật lý (tableoid) và loại bút toán
SELECT
    tableoid::regclass AS partition_table,
    entry_type,
    COUNT(*) AS entry_count,
    SUM(amount) AS total_amount
FROM ledger_entries
GROUP BY tableoid, entry_type
ORDER BY partition_table, entry_type;
