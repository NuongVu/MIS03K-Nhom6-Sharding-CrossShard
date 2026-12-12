-- ==============================================================================
-- Tệp: sql/03_verify.sql
-- Mô tả: Bước 2 – Kiểm tra tính đúng đắn của phân mảnh, bảo toàn số dư đầu kỳ
--        và dùng EXPLAIN (ANALYZE, BUFFERS) chứng minh Partition Pruning
-- ==============================================================================

-- 1. Thống kê số lượng bản ghi và kiểm tra quy tắc phân mảnh trên shard hiện tại
SELECT
    current_database() AS shard_db,
    (SELECT COUNT(*) FROM accounts) AS total_accounts,
    (SELECT COUNT(*) FROM accounts WHERE MOD(account_id, 4) <> shard_id) AS misplaced_accounts,
    (SELECT COUNT(*) FROM transfers) AS total_transfers,
    (SELECT COUNT(*) FROM ledger_entries) AS total_ledger_entries,
    (SELECT SUM(opening_balance) FROM accounts) AS sum_opening_balance,
    (SELECT SUM(balance) FROM accounts) AS sum_current_balance,
    (SELECT SUM(balance) - SUM(opening_balance) FROM accounts) AS net_diff;

-- 2. Kiểm tra phân bố bản ghi theo từng phân vùng tháng (Partition Distribution)
SELECT
    tableoid::regclass AS partition_name,
    COUNT(*) AS row_count
FROM ledger_entries
GROUP BY tableoid
ORDER BY partition_name;

-- 3. [EXPLAIN 1] Truy vấn lọc theo created_at trong tháng 11/2026:
--    Chứng minh Partition Pruning loại bỏ các phân vùng 2026_10, 2026_12, 2027_01,
--    chỉ quét đúng phân vùng transfers_2026_11.
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*), SUM(amount)
FROM transfers
WHERE created_at >= TIMESTAMPTZ '2026-11-01 00:00:00+07'
  AND created_at <  TIMESTAMPTZ '2026-12-01 00:00:00+07';

-- 4. [EXPLAIN 2] Truy vấn sao kê tài khoản 101 trong tháng 12/2026 (trên shard_1):
--    Chứng minh chỉ chạm phân vùng nóng ledger_entries_2026_12 qua chỉ mục cục bộ.
EXPLAIN (ANALYZE, BUFFERS)
SELECT entry_id, transfer_id, entry_type, amount, balance_after, created_at
FROM ledger_entries
WHERE account_id = 101
  AND created_at >= TIMESTAMPTZ '2026-12-01 00:00:00+07'
  AND created_at <  TIMESTAMPTZ '2027-01-01 00:00:00+07'
ORDER BY created_at DESC
LIMIT 20;

-- 5. [EXPLAIN 3 - Đối chứng] Truy vấn không lọc theo cột phân vùng created_at:
--    Bộ tối ưu buộc phải dùng nút Append quét qua toàn bộ các phân vùng.
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM transfers
WHERE tx_state = 'DEBITED';
