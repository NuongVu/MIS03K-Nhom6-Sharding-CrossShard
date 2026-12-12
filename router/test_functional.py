#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Bước 3d: Kịch bản kiểm thử chức năng toàn diện cho tầng Router trên 13 tài khoản mẫu
(mỗi tài khoản 10.000.000 VND, tổng số dư toàn cụm 4 shard = 130.000.000 VND):
  (a) Giao dịch nội shard: chuyển 500.000 đ từ ACC_101 -> ACC_205 (cùng shard 1)
  (b) Chiến lược A (2PC): chuyển 500.000 đ từ ACC_101 (shard 1) -> ACC_206 (shard 2)
  (c) Chiến lược B (Saga): chuyển 500.000 đ từ ACC_101 (shard 1) -> ACC_206 (shard 2)
  (d1) Kiểm thử chống trùng lặp: gửi lại TEST-SAGA-1 và TEST-2PC-1 -> trả về DUPLICATE, số dư không đổi
  (d2) Kiểm thử bù trừ Saga: giả lập shard đích lỗi quá 3 lần khi chuyển 300.000 đ từ
       ACC_307 (shard 3) -> ACC_412 (shard 0) -> hoàn tiền COMP_CREDIT, trạng thái COMPENSATED
  (d3) Đối soát tổng số dư trên cả 4 shard = 130.000.000 đ (bảo toàn tuyệt đối).
"""

from __future__ import annotations

import os
import sys
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from router.router import NUM_SHARDS, ShardRouter, shard_of


# 13 tài khoản kiểm thử phân bổ trên 4 shard theo quy tắc shard_id = account_id % 4
TEST_ACCOUNTS = [
    100, 204, 412, 500,  # shard 0 (4 tài khoản)
    101, 205, 301,       # shard 1 (3 tài khoản)
    102, 206, 302,       # shard 2 (3 tài khoản)
    103, 207, 307,       # shard 3 (3 tài khoản)
]
INIT_BALANCE = Decimal("10000000.00")  # 10.000.000 VND / tài khoản


def setup_13_test_accounts(router: ShardRouter) -> None:
    for k in range(NUM_SHARDS):
        conn = router._get_conn(k)
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE coordinator_log, processed_credits, idempotency_keys, ledger_entries, transfers, accounts RESTART IDENTITY;"
            )
    for acc_id in TEST_ACCOUNTS:
        k = shard_of(acc_id)
        conn = router._get_conn(k)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO accounts (
                    account_id, shard_id, customer_id, currency,
                    opening_balance, balance, hold_amount, status
                )
                VALUES (%s, %s, %s, 'VND', %s, %s, 0.00, 'ACTIVE');
                """,
                (acc_id, k, 9000 + acc_id, INIT_BALANCE, INIT_BALANCE),
            )


def get_balance(router: ShardRouter, acc_id: int) -> Decimal:
    conn = router._get_conn(shard_of(acc_id))
    with conn.cursor() as cur:
        cur.execute("SELECT balance FROM accounts WHERE account_id = %s;", (acc_id,))
        return cur.fetchone()[0]


def total_cluster_balance(router: ShardRouter) -> Decimal:
    total = Decimal("0.00")
    for k in range(NUM_SHARDS):
        conn = router._get_conn(k)
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(SUM(balance), 0) FROM accounts;")
            total += cur.fetchone()[0]
    return total


def main() -> None:
    router = ShardRouter(lock_timeout_ms=2000, saga_max_retries=3, saga_base_backoff_s=0.5)
    try:
        print("=== Khởi tạo 13 tài khoản kiểm thử trên 4 shard (tổng 130.000.000 VND) ===")
        setup_13_test_accounts(router)
        assert total_cluster_balance(router) == Decimal("130000000.00")

        # (a) Luồng nội shard: ACC_101 -> ACC_205 (cùng shard 1), 500.000 VND
        r_local = router.transfer(101, 205, 500000, "TEST-LOCAL-1", strategy="SAGA")
        print(f"[a. LOCAL] {r_local} | ACC_101={get_balance(router, 101):,.0f} | ACC_205={get_balance(router, 205):,.0f}")
        assert r_local.status == "COMPLETED" and not r_local.is_cross_shard
        assert get_balance(router, 101) == Decimal("9500000.00")
        assert get_balance(router, 205) == Decimal("10500000.00")

        # (b) Chiến lược A (2PC): ACC_101 (shard 1) -> ACC_206 (shard 2), 500.000 VND
        r_2pc = router.transfer(101, 206, 500000, "TEST-2PC-1", strategy="2PC")
        print(f"[b. 2PC  ] {r_2pc} | ACC_101={get_balance(router, 101):,.0f} | ACC_206={get_balance(router, 206):,.0f}")
        assert r_2pc.status == "COMPLETED" and r_2pc.is_cross_shard
        assert get_balance(router, 101) == Decimal("9000000.00")
        assert get_balance(router, 206) == Decimal("10500000.00")

        # (c) Chiến lược B (SAGA): ACC_101 (shard 1) -> ACC_206 (shard 2), 500.000 VND
        r_saga = router.transfer(101, 206, 500000, "TEST-SAGA-1", strategy="SAGA")
        print(f"[c. SAGA ] {r_saga} | ACC_101={get_balance(router, 101):,.0f} | ACC_206={get_balance(router, 206):,.0f}")
        assert r_saga.status == "COMPLETED" and r_saga.is_cross_shard
        assert get_balance(router, 101) == Decimal("8500000.00")
        assert get_balance(router, 206) == Decimal("11000000.00")

        # (d1) Kiểm thử Idempotency: gửi lại cùng idempotency_key -> DUPLICATE, số dư giữ nguyên
        dup_saga = router.transfer(101, 206, 500000, "TEST-SAGA-1", strategy="SAGA")
        dup_2pc = router.transfer(101, 206, 500000, "TEST-2PC-1", strategy="2PC")
        print(f"[d1. DUP ] retry SAGA={dup_saga.status}, retry 2PC={dup_2pc.status}")
        assert dup_saga.status == "DUPLICATE" and dup_2pc.status == "DUPLICATE"
        assert get_balance(router, 101) == Decimal("8500000.00")
        assert get_balance(router, 206) == Decimal("11000000.00")

        # (d2) Kiểm thử Saga Bù trừ khi shard đích lỗi quá 3 lần retry (ACC_307 -> ACC_412, 300.000 VND)
        r_comp = router.transfer(
            307, 412, 300000, "TEST-SAGA-COMP-1", strategy="SAGA", simulate_dest_failures=4
        )
        print(f"[d2. COMP] {r_comp} | ACC_307={get_balance(router, 307):,.0f} | ACC_412={get_balance(router, 412):,.0f}")
        assert r_comp.status == "COMPENSATED" and r_comp.retries == 3
        assert get_balance(router, 307) == Decimal("10000000.00")
        assert get_balance(router, 412) == Decimal("10000000.00")

        # (d3) Bảo toàn tổng số dư toàn cụm = 130.000.000 VND
        final_total = total_cluster_balance(router)
        print(f"=== Tổng số dư 4 shard sau kiểm thử: {final_total:,.2f} VND (Chuẩn: 130,000,000.00 VND) ===")
        assert final_total == Decimal("130000000.00")
        print("[PASS] Toàn bộ kiểm thử chức năng LOCAL, 2PC, SAGA, Idempotency và Bù trừ đều ĐẠT!")
    finally:
        router.close()


if __name__ == "__main__":
    main()
