-- ==============================================================================
-- Tệp: sql/05_reconcile.sql
-- Mô tả: Bước 5 – Truy vấn đối soát trạng thái giao dịch và tính bảo toàn số dư
--        sau khi chạy tải benchmark và kịch bản bơm lỗi (Kịch bản 3).
--        Hệ thống hội tụ đúng khi các truy vấn phát hiện bất thường trả về (0 rows).
-- ==============================================================================

-- 1. Kiểm tra giao dịch còn kẹt ở trạng thái chuyển tiếp quá 2 phút (0 rows = đạt)
SELECT
    transfer_id,
    from_account_id,
    to_account_id,
    amount,
    tx_strategy,
    tx_state,
    updated_at
FROM transfers
WHERE tx_state IN ('INITIATED', 'DEBITED', 'COMPENSATING')
  AND updated_at < NOW() - INTERVAL '2 minutes';

-- 2. Kiểm tra giao dịch 2PC còn treo ở trạng thái in-doubt trong pg_prepared_xacts (0 rows = đạt)
SELECT
    gid,
    prepared,
    owner,
    database,
    NOW() - prepared AS stuck_duration
FROM pg_prepared_xacts;

-- 3. Kiểm tra chênh lệch giữa số dư hiện tại (accounts.balance) và
--    số dư đầu kỳ cộng tổng biến động sổ cái ghi kép trên từng tài khoản (0 rows = đạt)
SELECT
    a.account_id,
    a.opening_balance,
    a.balance AS current_balance,
    COALESCE(SUM(
        CASE l.entry_type
            WHEN 'CREDIT'      THEN  l.amount
            WHEN 'COMP_CREDIT' THEN  l.amount
            WHEN 'DEBIT'       THEN -l.amount
            ELSE 0
        END
    ), 0) AS ledger_delta
FROM accounts a
LEFT JOIN ledger_entries l ON a.account_id = l.account_id
GROUP BY a.account_id, a.opening_balance, a.balance
HAVING a.balance <> a.opening_balance + COALESCE(SUM(
        CASE l.entry_type
            WHEN 'CREDIT'      THEN  l.amount
            WHEN 'COMP_CREDIT' THEN  l.amount
            WHEN 'DEBIT'       THEN -l.amount
            ELSE 0
        END
    ), 0);
