-- ==============================================================================
-- Tệp: sql/01_schema.sql
-- Mô tả: Khởi tạo lược đồ Sharding + Range Partitioning theo tháng trên từng Shard
--        (Chạy độc lập trên cả 4 nút: bank_shard_0 .. bank_shard_3)
-- ==============================================================================

BEGIN;

DROP TABLE IF EXISTS coordinator_log CASCADE;
DROP TABLE IF EXISTS processed_credits CASCADE;
DROP TABLE IF EXISTS idempotency_keys CASCADE;
DROP TABLE IF EXISTS ledger_entries CASCADE;
DROP TABLE IF EXISTS transfers CASCADE;
DROP TABLE IF EXISTS accounts CASCADE;

-- 1. Bảng tài khoản (Không phân vùng để tra cứu/khóa theo PK account_id đạt O(log N) tối ưu)
CREATE TABLE accounts (
    account_id      BIGINT PRIMARY KEY,
    shard_id        SMALLINT NOT NULL CHECK (shard_id BETWEEN 0 AND 3),
    customer_id     BIGINT NOT NULL,
    currency        CHAR(3) NOT NULL DEFAULT 'VND',
    opening_balance NUMERIC(18, 2) NOT NULL CHECK (opening_balance >= 0),
    balance         NUMERIC(18, 2) NOT NULL CHECK (balance >= 0),
    hold_amount     NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (hold_amount >= 0),
    status          VARCHAR(16) NOT NULL DEFAULT 'ACTIVE'
                    CHECK (status IN ('ACTIVE', 'LOCKED', 'CLOSED')),
    version         BIGINT NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Quy tắc tách rời phân mảnh (Disjointness): mọi tài khoản nằm đúng shard = account_id % 4
    CONSTRAINT chk_account_shard_map CHECK (MOD(account_id, 4) = shard_id),
    CONSTRAINT chk_available_balance CHECK (balance >= hold_amount)
);

-- 2. Bảng theo dõi vòng đời lệnh chuyển tiền (Range Partitioning theo tháng trên created_at)
CREATE TABLE transfers (
    transfer_id     UUID NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    from_account_id BIGINT NOT NULL,
    to_account_id   BIGINT NOT NULL,
    amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    tx_strategy     VARCHAR(16) NOT NULL
                    CHECK (tx_strategy IN ('LOCAL', '2PC', 'SAGA')),
    tx_state        VARCHAR(24) NOT NULL
                    CHECK (tx_state IN (
                        'INITIATED', 'DEBITED', 'COMPLETED',
                        'COMPENSATING', 'COMPENSATED', 'FAILED'
                    )),
    failure_reason  TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (transfer_id, created_at),
    CHECK (from_account_id <> to_account_id)
) PARTITION BY RANGE (created_at);

CREATE TABLE transfers_2026_10 PARTITION OF transfers
    FOR VALUES FROM ('2026-10-01 00:00:00+07') TO ('2026-11-01 00:00:00+07');

CREATE TABLE transfers_2026_11 PARTITION OF transfers
    FOR VALUES FROM ('2026-11-01 00:00:00+07') TO ('2026-12-01 00:00:00+07');

CREATE TABLE transfers_2026_12 PARTITION OF transfers
    FOR VALUES FROM ('2026-12-01 00:00:00+07') TO ('2027-01-01 00:00:00+07');

CREATE TABLE transfers_2027_01 PARTITION OF transfers
    FOR VALUES FROM ('2027-01-01 00:00:00+07') TO ('2027-02-01 00:00:00+07');

-- 3. Bảng sổ cái bất biến ghi kép (Append-only Ledger - Range Partitioning theo tháng)
CREATE TABLE ledger_entries (
    entry_id        BIGSERIAL NOT NULL,
    transfer_id     UUID NOT NULL,
    account_id      BIGINT NOT NULL,
    entry_type      VARCHAR(16) NOT NULL
                    CHECK (entry_type IN ('DEBIT', 'CREDIT', 'COMP_CREDIT')),
    amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    balance_after   NUMERIC(18, 2) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (entry_id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE ledger_entries_2026_10 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-10-01 00:00:00+07') TO ('2026-11-01 00:00:00+07');

CREATE TABLE ledger_entries_2026_11 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-11-01 00:00:00+07') TO ('2026-12-01 00:00:00+07');

CREATE TABLE ledger_entries_2026_12 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-12-01 00:00:00+07') TO ('2027-01-01 00:00:00+07');

CREATE TABLE ledger_entries_2027_01 PARTITION OF ledger_entries
    FOR VALUES FROM ('2027-01-01 00:00:00+07') TO ('2027-02-01 00:00:00+07');

-- Chỉ mục cục bộ trên từng phân vùng phục vụ truy vấn sao kê và quét giao dịch kẹt
CREATE INDEX idx_ledger_account_time  ON ledger_entries (account_id, created_at DESC);
CREATE INDEX idx_transfers_state_time ON transfers (tx_state, updated_at);
CREATE INDEX idx_transfers_idem_time  ON transfers (idempotency_key, created_at);

-- 4. Bảng khóa chống trùng lặp tại Shard nguồn (Cố ý KHÔNG phân vùng theo created_at
--    để đảm bảo tính duy nhất toàn cục xuyên mọi mốc thời gian gửi lại yêu cầu)
CREATE TABLE idempotency_keys (
    idempotency_key VARCHAR(128) PRIMARY KEY,
    transfer_id     UUID NOT NULL,
    from_account_id BIGINT NOT NULL,
    to_account_id   BIGINT NOT NULL,
    amount          NUMERIC(18, 2) NOT NULL,
    tx_strategy     VARCHAR(16) NOT NULL,
    tx_state        VARCHAR(24) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Bảng đánh dấu ghi có/chặn ghi có muộn tại Shard đích (Phục vụ Saga Idempotency & Bù trừ)
CREATE TABLE processed_credits (
    transfer_id     UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    to_account_id   BIGINT NOT NULL,
    amount          NUMERIC(18, 2) NOT NULL,
    credit_status   VARCHAR(16) NOT NULL
                    CHECK (credit_status IN ('CREDITED', 'CANCELLED')),
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. Bảng nhật ký quyết định của Điều phối viên 2PC (Phục vụ phục hồi theo Presumed Abort)
CREATE TABLE coordinator_log (
    transfer_id     UUID PRIMARY KEY,
    gxid_source     VARCHAR(128) NOT NULL,
    gxid_dest       VARCHAR(128) NOT NULL,
    source_shard    SMALLINT NOT NULL,
    dest_shard      SMALLINT NOT NULL,
    decision        VARCHAR(16) NOT NULL
                    CHECK (decision IN ('PREPARING', 'COMMIT', 'ABORT')),
    resolved        BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMIT;
