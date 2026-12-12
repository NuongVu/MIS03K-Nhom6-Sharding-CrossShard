-- ==============================================================================
-- Tệp: sql/02_seed.sql
-- Mô tả: Bước 2 – Nạp bộ dữ liệu kiểm thử (testbed) cho từng shard_k (k = 0..3):
--        - 50.000 tài khoản/shard (tổng 200.000 tài khoản trên 4 shard), account_id % 4 = k
--          (5 tài khoản nóng 4..8 được nạp 10^12 VND; tài khoản thường nạp 100.000.000 VND)
--        - 125.000 lệnh chuyển lịch sử LOCAL trong tháng 11/2026 (tổng 500.000 lệnh)
--        - 250.000 bút toán sổ cái tương ứng (tổng 1.000.000 bút toán), tính balance_after
--          bằng hàm cửa sổ SUM() OVER (PARTITION BY account_id ORDER BY created_at)
--        - Cập nhật số dư hiện tại và chạy VACUUM ANALYZE
-- ==============================================================================

DO $$
DECLARE
    v_shard SMALLINT;
BEGIN
    -- Tự động suy ra chỉ số shard k (0..3) từ tên database bank_shard_k
    v_shard := CAST(RIGHT(current_database(), 1) AS SMALLINT);
    RAISE NOTICE 'Đang nạp dữ liệu testbed cho % (shard_id = %)...', current_database(), v_shard;

    TRUNCATE TABLE coordinator_log, processed_credits, idempotency_keys, ledger_entries, transfers, accounts RESTART IDENTITY;

    -- 1. Tạo 50.000 tài khoản tuân thủ quy tắc account_id % 4 = v_shard
    --    Dãy account_id: (g - 1)*4 + v_shard + 4  => bao phủ các ID: 4,5,6,7,8, 101, 205, 206, 307, 412...
    INSERT INTO accounts (
        account_id, shard_id, customer_id, currency,
        opening_balance, balance, hold_amount, status, version, updated_at
    )
    SELECT
        acc_id,
        v_shard,
        1000000 + acc_id,
        'VND',
        init_bal,
        init_bal,
        0.00,
        'ACTIVE',
        1,
        TIMESTAMPTZ '2026-11-01 00:00:00+07'
    FROM (
        SELECT
            ((g - 1) * 4 + v_shard + 4)::BIGINT AS acc_id,
            CASE
                WHEN ((g - 1) * 4 + v_shard + 4) IN (4, 5, 6, 7, 8)
                    THEN 1000000000000.00::NUMERIC(18, 2) -- 10^12 VND cho 5 tài khoản nóng
                ELSE 100000000.00::NUMERIC(18, 2)         -- 100.000.000 VND cho tài khoản thường
            END AS init_bal
        FROM generate_series(1, 50000) AS g
    ) s;

    -- 2. Tạo 125.000 lệnh chuyển lịch sử LOCAL trong tháng 11/2026 (nằm gọn trong phân vùng 2026_11)
    CREATE TEMP TABLE tmp_hist_tx ON COMMIT DROP AS
    SELECT
        (
            substr(md5_hex, 1, 8) || '-' ||
            substr(md5_hex, 9, 4) || '-4' ||
            substr(md5_hex, 14, 3) || '-a' ||
            substr(md5_hex, 18, 3) || '-' ||
            substr(md5_hex, 21, 12)
        )::UUID AS transfer_id,
        'SEED-S' || v_shard || '-' || n AS idempotency_key,
        (((n - 1) % 50000) * 4 + v_shard + 4)::BIGINT AS from_account_id,
        ((((n - 1 + 17 + (n % 97)) % 50000)) * 4 + v_shard + 4)::BIGINT AS to_account_id,
        ((1 + (n % 20)) * 10000.00)::NUMERIC(18, 2) AS amount,
        TIMESTAMPTZ '2026-11-01 00:00:00+07' + (n * INTERVAL '20 seconds') AS created_at
    FROM (
        SELECT n, md5('nhom6-shard-' || v_shard || '-tx-' || n) AS md5_hex
        FROM generate_series(1, 125000) AS n
    ) raw;

    INSERT INTO transfers (
        transfer_id, idempotency_key, from_account_id, to_account_id,
        amount, tx_strategy, tx_state, created_at, updated_at
    )
    SELECT
        transfer_id, idempotency_key, from_account_id, to_account_id,
        amount, 'LOCAL', 'COMPLETED', created_at, created_at
    FROM tmp_hist_tx;

    -- 3. Tạo 250.000 bút toán sổ cái (125.000 DEBIT + 125.000 CREDIT) với balance_after tính lũy kế bằng hàm cửa sổ
    CREATE TEMP TABLE tmp_raw_entries ON COMMIT DROP AS
    SELECT
        t.transfer_id,
        t.from_account_id AS account_id,
        'DEBIT'::VARCHAR(16) AS entry_type,
        t.amount,
        -t.amount AS signed_amount,
        t.created_at,
        1 AS ord
    FROM tmp_hist_tx t
    UNION ALL
    SELECT
        t.transfer_id,
        t.to_account_id AS account_id,
        'CREDIT'::VARCHAR(16) AS entry_type,
        t.amount,
        t.amount AS signed_amount,
        t.created_at,
        2 AS ord
    FROM tmp_hist_tx t;

    INSERT INTO ledger_entries (
        transfer_id, account_id, entry_type, amount, balance_after, created_at
    )
    SELECT
        e.transfer_id,
        e.account_id,
        e.entry_type,
        e.amount,
        a.opening_balance + SUM(e.signed_amount) OVER (
            PARTITION BY e.account_id
            ORDER BY e.created_at, e.ord, e.transfer_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS balance_after,
        e.created_at
    FROM tmp_raw_entries e
    JOIN accounts a ON a.account_id = e.account_id
    ORDER BY e.created_at, e.ord;

    -- 4. Cập nhật số dư hiện tại của từng tài khoản bằng opening_balance + tổng biến động sổ cái
    UPDATE accounts a
    SET balance = a.opening_balance + d.net_delta,
        updated_at = TIMESTAMPTZ '2026-11-30 23:59:59+07'
    FROM (
        SELECT account_id, SUM(signed_amount) AS net_delta
        FROM tmp_raw_entries
        GROUP BY account_id
    ) d
    WHERE a.account_id = d.account_id;
END $$;

-- 5. Cập nhật thống kê database statistics cho bộ tối ưu truy vấn trước khi benchmark
VACUUM ANALYZE accounts;
VACUUM ANALYZE transfers;
VACUUM ANALYZE ledger_entries;
VACUUM ANALYZE idempotency_keys;
VACUUM ANALYZE processed_credits;
