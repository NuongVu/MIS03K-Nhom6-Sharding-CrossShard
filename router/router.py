#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Bước 3: Tầng định tuyến (Shard Router) và Điều phối giao dịch chuyển tiền xuyên Shard.
Hỗ trợ 3 cơ chế thực thi trên cụm 4 Shard PostgreSQL 16 (psycopg 3):
  1. LOCAL : Giao dịch ACID cục bộ khi hai tài khoản cùng nằm trên một shard.
  2. 2PC   : Chiến lược A – Cam kết mạnh đồng bộ (PREPARE TRANSACTION / COMMIT PREPARED)
             kèm nhật ký điều phối coordinator_log và phục hồi theo Presumed Abort.
  3. SAGA  : Chiến lược B – Chuỗi giao dịch cục bộ có trạng thái trung gian (INITIATED ->
             DEBITED -> COMPLETED | COMPENSATING -> COMPENSATED), chống trùng lặp
             (idempotency_keys, processed_credits), retry lũy thừa và bù trừ COMP_CREDIT.
"""

from __future__ import annotations

import os
import random
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Dict, List, Optional

import psycopg


NUM_SHARDS = 4


def shard_of(account_id: int) -> int:
    """Ánh xạ tài khoản về shard theo hàm băm modulo: shard_id = account_id mod 4."""
    return account_id % NUM_SHARDS


def default_shard_dsns() -> Dict[int, str]:
    """Đọc cấu hình kết nối 4 shard từ biến môi trường (mặc định cổng 5430..5433)."""
    env_dsns = os.getenv("SHARD_DSNS", "").strip()
    if env_dsns:
        parts = [p.strip() for p in env_dsns.split(",") if p.strip()]
        return {i: parts[i] for i in range(len(parts))}

    host = os.getenv("PGHOST", "127.0.0.1")
    base_port = int(os.getenv("BASE_PORT", "5430"))
    user = os.getenv("PGUSER", "lab_user")
    password = os.getenv("PGPASSWORD", "lab_password")
    return {
        k: f"host={host} port={base_port + k} dbname=bank_shard_{k} user={user} password={password}"
        for k in range(NUM_SHARDS)
    }


@dataclass
class TransferResult:
    status: str  # 'COMPLETED' | 'DUPLICATE' | 'COMPENSATED' | 'ABORTED' | 'FAILED'
    transfer_id: str
    tx_strategy: str  # 'LOCAL' | '2PC' | 'SAGA'
    is_cross_shard: bool
    retries: int = 0
    reason: Optional[str] = None


class BusinessRuleError(Exception):
    """Lỗi nghiệp vụ không thể khắc phục bằng retry (không đủ số dư, tài khoản bị khóa/đóng)."""


class SimulatedDestFault(Exception):
    """Lỗi giả lập tại shard đích phục vụ kiểm thử cơ chế retry và giao dịch bù trừ Saga."""


class ShardRouter:
    """
    Bộ định tuyến và điều phối giao dịch giữ sẵn 4 kết nối tới 4 shard.
    Mọi kết nối chạy ở chế độ autocommit=True để điều khiển tường minh các khối
    BEGIN / COMMIT / ROLLBACK / PREPARE TRANSACTION / COMMIT PREPARED.
    """

    def __init__(
        self,
        dsns: Optional[Dict[int, str]] = None,
        connect_timeout_s: int = 3,
        lock_timeout_ms: int = 2000,
        saga_max_retries: int = 3,
        saga_base_backoff_s: float = 0.5,
        saga_jitter: bool = False,
    ) -> None:
        self.dsns = dsns or default_shard_dsns()
        self.connect_timeout_s = connect_timeout_s
        self.lock_timeout_ms = lock_timeout_ms
        self.saga_max_retries = saga_max_retries
        self.saga_base_backoff_s = saga_base_backoff_s
        self.saga_jitter = saga_jitter
        self.conns: Dict[int, psycopg.Connection] = {}
        self._connect_all()

    def _connect_shard(self, shard_id: int) -> psycopg.Connection:
        conn = psycopg.connect(
            self.dsns[shard_id],
            connect_timeout=self.connect_timeout_s,
            autocommit=True,
        )
        with conn.cursor() as cur:
            cur.execute(f"SET lock_timeout = '{self.lock_timeout_ms}ms';")
            cur.execute("SET idle_in_transaction_session_timeout = '15s';")
        self.conns[shard_id] = conn
        return conn

    def _connect_all(self) -> None:
        for k in range(NUM_SHARDS):
            self._connect_shard(k)

    def _get_conn(self, shard_id: int) -> psycopg.Connection:
        conn = self.conns.get(shard_id)
        if conn is None or conn.closed or conn.broken:
            conn = self._connect_shard(shard_id)
        return conn

    def _safe_rollback(self, shard_id: int) -> None:
        conn = self.conns.get(shard_id)
        if conn is None or conn.closed:
            return
        try:
            if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                conn.execute("ROLLBACK;")
        except psycopg.Error:
            try:
                conn.close()
            except Exception:
                pass
            self.conns.pop(shard_id, None)

    def close(self) -> None:
        for conn in list(self.conns.values()):
            try:
                conn.close()
            except Exception:
                pass
        self.conns.clear()

    # ==========================================================================
    # Điểm vào chính của Router
    # ==========================================================================
    def transfer(
        self,
        from_account_id: int,
        to_account_id: int,
        amount: Decimal | int | float,
        idempotency_key: str,
        strategy: str = "SAGA",
        simulate_dest_failures: int = 0,
    ) -> TransferResult:
        if from_account_id == to_account_id:
            raise ValueError("Tài khoản nguồn và tài khoản đích không được trùng nhau.")

        amt = Decimal(str(amount)).quantize(Decimal("0.01"))
        src_shard = shard_of(from_account_id)
        dst_shard = shard_of(to_account_id)

        if src_shard == dst_shard:
            return self._execute_local(from_account_id, to_account_id, amt, idempotency_key, src_shard)

        strat = strategy.upper()
        if strat == "2PC":
            return self._execute_2pc(from_account_id, to_account_id, amt, idempotency_key, src_shard, dst_shard)
        if strat == "SAGA":
            return self._execute_saga(
                from_account_id,
                to_account_id,
                amt,
                idempotency_key,
                src_shard,
                dst_shard,
                simulate_dest_failures=simulate_dest_failures,
            )
        raise ValueError(f"Chiến lược không hợp lệ: {strategy}")

    # ==========================================================================
    # a) Giao dịch nội Shard (LOCAL ACID)
    # ==========================================================================
    def _execute_local(
        self,
        from_id: int,
        to_id: int,
        amount: Decimal,
        idem_key: str,
        shard_id: int,
    ) -> TransferResult:
        tx_id = str(uuid.uuid4())
        conn = self._get_conn(shard_id)
        try:
            with conn.cursor() as cur:
                cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")

                # 1. Chốt chặn chống gửi trùng (idempotency_keys)
                cur.execute(
                    """
                    INSERT INTO idempotency_keys (
                        idempotency_key, transfer_id, from_account_id, to_account_id,
                        amount, tx_strategy, tx_state
                    )
                    VALUES (%s, %s, %s, %s, %s, 'LOCAL', 'COMPLETED')
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING transfer_id;
                    """,
                    (idem_key, tx_id, from_id, to_id, amount),
                )
                if cur.fetchone() is None:
                    cur.execute(
                        "SELECT transfer_id, tx_state FROM idempotency_keys WHERE idempotency_key = %s;",
                        (idem_key,),
                    )
                    existing = cur.fetchone()
                    cur.execute("ROLLBACK;")
                    return TransferResult(
                        status="DUPLICATE",
                        transfer_id=str(existing[0]) if existing else tx_id,
                        tx_strategy="LOCAL",
                        is_cross_shard=False,
                        reason=f"existing_state={existing[1] if existing else 'UNKNOWN'}",
                    )

                # 2. Khóa 2 tài khoản theo thứ tự account_id tăng dần để triệt tiêu deadlock cục bộ
                first_id, second_id = (from_id, to_id) if from_id < to_id else (to_id, from_id)
                cur.execute(
                    """
                    SELECT account_id, balance, hold_amount, status
                    FROM accounts
                    WHERE account_id IN (%s, %s)
                    ORDER BY account_id ASC
                    FOR UPDATE;
                    """,
                    (first_id, second_id),
                )
                rows = {r[0]: r for r in cur.fetchall()}
                if from_id not in rows or to_id not in rows:
                    cur.execute("ROLLBACK;")
                    return TransferResult("ABORTED", tx_id, "LOCAL", False, reason="ACCOUNT_NOT_FOUND")

                _, from_bal, from_hold, from_status = rows[from_id]
                _, to_bal, _, to_status = rows[to_id]

                if from_status != "ACTIVE" or to_status != "ACTIVE":
                    cur.execute("ROLLBACK;")
                    return TransferResult("ABORTED", tx_id, "LOCAL", False, reason="ACCOUNT_INACTIVE")
                if (from_bal - from_hold) < amount:
                    cur.execute("ROLLBACK;")
                    return TransferResult("ABORTED", tx_id, "LOCAL", False, reason="INSUFFICIENT_FUNDS")

                new_from_bal = from_bal - amount
                new_to_bal = to_bal + amount

                # 3. Cập nhật số dư, ghi 2 bút toán DEBIT/CREDIT và bản ghi transfers
                cur.execute(
                    "UPDATE accounts SET balance = %s, version = version + 1, updated_at = NOW() WHERE account_id = %s;",
                    (new_from_bal, from_id),
                )
                cur.execute(
                    "UPDATE accounts SET balance = %s, version = version + 1, updated_at = NOW() WHERE account_id = %s;",
                    (new_to_bal, to_id),
                )
                cur.execute(
                    """
                    INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
                    VALUES (%s, %s, 'DEBIT', %s, %s),
                           (%s, %s, 'CREDIT', %s, %s);
                    """,
                    (tx_id, from_id, amount, new_from_bal, tx_id, to_id, amount, new_to_bal),
                )
                cur.execute(
                    """
                    INSERT INTO transfers (
                        transfer_id, idempotency_key, from_account_id, to_account_id,
                        amount, tx_strategy, tx_state
                    )
                    VALUES (%s, %s, %s, %s, %s, 'LOCAL', 'COMPLETED');
                    """,
                    (tx_id, idem_key, from_id, to_id, amount),
                )
                cur.execute("COMMIT;")
                return TransferResult("COMPLETED", tx_id, "LOCAL", False)

        except psycopg.Error as exc:
            self._safe_rollback(shard_id)
            return TransferResult("ABORTED", tx_id, "LOCAL", False, reason=exc.sqlstate or str(exc))

    # ==========================================================================
    # b) Chiến lược A – Cam kết mạnh đồng bộ (Two-Phase Commit - 2PC)
    #    4 lần ghi WAL bền vững (2 PREPARE + 2 COMMIT PREPARED), ~7 câu lệnh dữ liệu
    # ==========================================================================
    def _execute_2pc(
        self,
        from_id: int,
        to_id: int,
        amount: Decimal,
        idem_key: str,
        src_shard: int,
        dst_shard: int,
    ) -> TransferResult:
        tx_id = str(uuid.uuid4())
        compact_id = tx_id.replace("-", "")
        gxid_src = f"tx_{compact_id}_s{src_shard}"
        gxid_dst = f"tx_{compact_id}_d{dst_shard}"

        src_conn = self._get_conn(src_shard)
        dst_conn = self._get_conn(dst_shard)

        src_prepared = False
        dst_prepared = False

        try:
            # --- Mở giao dịch trên cả hai nhánh; khóa theo thứ tự account_id tăng dần để giảm bế tắc ---
            with src_conn.cursor() as src_cur, dst_conn.cursor() as dst_cur:
                src_cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")

                # 1. Kiểm tra idempotency trên shard nguồn
                src_cur.execute(
                    """
                    INSERT INTO idempotency_keys (
                        idempotency_key, transfer_id, from_account_id, to_account_id,
                        amount, tx_strategy, tx_state
                    )
                    VALUES (%s, %s, %s, %s, %s, '2PC', 'COMPLETED')
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING transfer_id;
                    """,
                    (idem_key, tx_id, from_id, to_id, amount),
                )
                if src_cur.fetchone() is None:
                    src_cur.execute(
                        "SELECT transfer_id, tx_state FROM idempotency_keys WHERE idempotency_key = %s;",
                        (idem_key,),
                    )
                    existing = src_cur.fetchone()
                    src_cur.execute("ROLLBACK;")
                    return TransferResult(
                        status="DUPLICATE",
                        transfer_id=str(existing[0]) if existing else tx_id,
                        tx_strategy="2PC",
                        is_cross_shard=True,
                        reason=f"existing_state={existing[1] if existing else 'UNKNOWN'}",
                    )

                dst_cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")

                def _debit_source() -> Optional[Decimal]:
                    src_cur.execute(
                        """
                        UPDATE accounts
                        SET balance = balance - %s, version = version + 1, updated_at = NOW()
                        WHERE account_id = %s AND status = 'ACTIVE' AND (balance - hold_amount) >= %s
                        RETURNING balance;
                        """,
                        (amount, from_id, amount),
                    )
                    r = src_cur.fetchone()
                    return r[0] if r else None

                def _credit_dest() -> Optional[Decimal]:
                    dst_cur.execute(
                        """
                        UPDATE accounts
                        SET balance = balance + %s, version = version + 1, updated_at = NOW()
                        WHERE account_id = %s AND status = 'ACTIVE'
                        RETURNING balance;
                        """,
                        (amount, to_id),
                    )
                    r = dst_cur.fetchone()
                    return r[0] if r else None

                if from_id < to_id:
                    new_src_bal = _debit_source()
                    if new_src_bal is None:
                        raise BusinessRuleError("SOURCE_DEBIT_REJECTED")
                    new_dst_bal = _credit_dest()
                    if new_dst_bal is None:
                        raise BusinessRuleError("DEST_CREDIT_REJECTED")
                else:
                    new_dst_bal = _credit_dest()
                    if new_dst_bal is None:
                        raise BusinessRuleError("DEST_CREDIT_REJECTED")
                    new_src_bal = _debit_source()
                    if new_src_bal is None:
                        raise BusinessRuleError("SOURCE_DEBIT_REJECTED")

                # Ghi bút toán sổ cái & bản ghi lệnh chuyển tiền trên 2 nhánh
                src_cur.execute(
                    """
                    INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
                    VALUES (%s, %s, 'DEBIT', %s, %s);
                    """,
                    (tx_id, from_id, amount, new_src_bal),
                )
                src_cur.execute(
                    """
                    INSERT INTO transfers (
                        transfer_id, idempotency_key, from_account_id, to_account_id,
                        amount, tx_strategy, tx_state
                    )
                    VALUES (%s, %s, %s, %s, %s, '2PC', 'COMPLETED');
                    """,
                    (tx_id, idem_key, from_id, to_id, amount),
                )
                dst_cur.execute(
                    """
                    INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
                    VALUES (%s, %s, 'CREDIT', %s, %s);
                    """,
                    (tx_id, to_id, amount, new_dst_bal),
                )

                # --- PHA 1: PREPARE TRANSACTION trên cả hai shard (ép ghi WAL bền vững) ---
                src_cur.execute(f"PREPARE TRANSACTION '{gxid_src}';")
                src_prepared = True

                dst_cur.execute(f"PREPARE TRANSACTION '{gxid_dst}';")
                dst_prepared = True

                # Ghi quyết định COMMIT vào coordinator_log (phục vụ Presumed Abort khi phục hồi)
                src_cur.execute(
                    """
                    INSERT INTO coordinator_log (
                        transfer_id, gxid_source, gxid_dest, source_shard, dest_shard, decision, resolved
                    )
                    VALUES (%s, %s, %s, %s, %s, 'COMMIT', FALSE);
                    """,
                    (tx_id, gxid_src, gxid_dst, src_shard, dst_shard),
                )

            # --- PHA 2: COMMIT PREPARED giải phóng khóa trên cả hai shard ---
            with src_conn.cursor() as src_cur:
                src_cur.execute(f"COMMIT PREPARED '{gxid_src}';")
            with dst_conn.cursor() as dst_cur:
                dst_cur.execute(f"COMMIT PREPARED '{gxid_dst}';")
            with src_conn.cursor() as src_cur:
                src_cur.execute(
                    "UPDATE coordinator_log SET resolved = TRUE, updated_at = NOW() WHERE transfer_id = %s;",
                    (tx_id,),
                )

            return TransferResult("COMPLETED", tx_id, "2PC", True)

        except (BusinessRuleError, psycopg.Error) as exc:
            # Nếu lỗi trước hoặc trong Pha 1 -> hủy mọi nhánh chưa chốt (Presumed Abort)
            if not src_prepared:
                self._safe_rollback(src_shard)
            else:
                try:
                    self._get_conn(src_shard).execute(f"ROLLBACK PREPARED '{gxid_src}';")
                except psycopg.Error:
                    pass

            if not dst_prepared:
                self._safe_rollback(dst_shard)
            else:
                try:
                    self._get_conn(dst_shard).execute(f"ROLLBACK PREPARED '{gxid_dst}';")
                except psycopg.Error:
                    pass

            reason = exc.sqlstate if isinstance(exc, psycopg.Error) and exc.sqlstate else str(exc)
            return TransferResult("ABORTED", tx_id, "2PC", True, reason=reason)

    # ==========================================================================
    # c) Chiến lược B – Saga Bất đồng bộ có trạng thái trung gian & Bù trừ
    #    4 giao dịch cục bộ nối tiếp T1 -> T2 -> T3 -> T4 (hoặc Bù trừ COMP_CREDIT)
    # ==========================================================================
    def _execute_saga(
        self,
        from_id: int,
        to_id: int,
        amount: Decimal,
        idem_key: str,
        src_shard: int,
        dst_shard: int,
        simulate_dest_failures: int = 0,
    ) -> TransferResult:
        tx_id = str(uuid.uuid4())
        src_conn = self._get_conn(src_shard)

        # --- BƯỚC T1: Ghi nhận lệnh INITIATED và khóa chống trùng trên shard nguồn ---
        try:
            with src_conn.cursor() as cur:
                cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")
                cur.execute(
                    """
                    INSERT INTO idempotency_keys (
                        idempotency_key, transfer_id, from_account_id, to_account_id,
                        amount, tx_strategy, tx_state
                    )
                    VALUES (%s, %s, %s, %s, %s, 'SAGA', 'INITIATED')
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING transfer_id;
                    """,
                    (idem_key, tx_id, from_id, to_id, amount),
                )
                if cur.fetchone() is None:
                    cur.execute(
                        "SELECT transfer_id, tx_state FROM idempotency_keys WHERE idempotency_key = %s;",
                        (idem_key,),
                    )
                    existing = cur.fetchone()
                    cur.execute("ROLLBACK;")
                    return TransferResult(
                        status="DUPLICATE",
                        transfer_id=str(existing[0]) if existing else tx_id,
                        tx_strategy="SAGA",
                        is_cross_shard=True,
                        reason=f"existing_state={existing[1] if existing else 'UNKNOWN'}",
                    )

                cur.execute(
                    """
                    INSERT INTO transfers (
                        transfer_id, idempotency_key, from_account_id, to_account_id,
                        amount, tx_strategy, tx_state
                    )
                    VALUES (%s, %s, %s, %s, %s, 'SAGA', 'INITIATED')
                    RETURNING created_at;
                    """,
                    (tx_id, idem_key, from_id, to_id, amount),
                )
                tx_created_at = cur.fetchone()[0]
                cur.execute("COMMIT;")
        except psycopg.Error as exc:
            self._safe_rollback(src_shard)
            return TransferResult("ABORTED", tx_id, "SAGA", True, reason=exc.sqlstate or str(exc))

        # --- BƯỚC T2: Giao dịch cục bộ trừ tiền trên shard nguồn (nhả khóa ngay sau COMMIT) ---
        try:
            with src_conn.cursor() as cur:
                cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")
                cur.execute(
                    """
                    UPDATE accounts
                    SET balance = balance - %s, version = version + 1, updated_at = NOW()
                    WHERE account_id = %s AND status = 'ACTIVE' AND (balance - hold_amount) >= %s
                    RETURNING balance;
                    """,
                    (amount, from_id, amount),
                )
                row = cur.fetchone()
                if row is None:
                    cur.execute(
                        """
                        UPDATE transfers
                        SET tx_state = 'FAILED', failure_reason = 'INSUFFICIENT_OR_INACTIVE', updated_at = NOW()
                        WHERE transfer_id = %s AND created_at = %s;
                        """,
                        (tx_id, tx_created_at),
                    )
                    cur.execute(
                        "UPDATE idempotency_keys SET tx_state = 'FAILED', updated_at = NOW() WHERE idempotency_key = %s;",
                        (idem_key,),
                    )
                    cur.execute("COMMIT;")
                    return TransferResult("FAILED", tx_id, "SAGA", True, reason="SOURCE_DEBIT_REJECTED")

                new_src_bal = row[0]
                cur.execute(
                    """
                    INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
                    VALUES (%s, %s, 'DEBIT', %s, %s);
                    """,
                    (tx_id, from_id, amount, new_src_bal),
                )
                cur.execute(
                    """
                    UPDATE transfers
                    SET tx_state = 'DEBITED', updated_at = NOW()
                    WHERE transfer_id = %s AND created_at = %s;
                    """,
                    (tx_id, tx_created_at),
                )
                cur.execute(
                    "UPDATE idempotency_keys SET tx_state = 'DEBITED', updated_at = NOW() WHERE idempotency_key = %s;",
                    (idem_key,),
                )
                cur.execute("COMMIT;")
        except psycopg.Error as exc:
            self._safe_rollback(src_shard)
            return TransferResult("ABORTED", tx_id, "SAGA", True, reason=exc.sqlstate or str(exc))

        # --- BƯỚC T3: Ghi có trên shard đích kèm Idempotency & Retry lũy thừa ---
        retries_used = 0
        last_error = ""
        credited_ok = False

        for attempt in range(self.saga_max_retries + 1):
            try:
                if attempt < simulate_dest_failures:
                    raise SimulatedDestFault(f"SIMULATED_DEST_TIMEOUT_ATTEMPT_{attempt + 1}")

                dst_conn = self._get_conn(dst_shard)
                with dst_conn.cursor() as dst_cur:
                    dst_cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")
                    dst_cur.execute(
                        """
                        INSERT INTO processed_credits (
                            transfer_id, idempotency_key, to_account_id, amount, credit_status
                        )
                        VALUES (%s, %s, %s, %s, 'CREDITED')
                        ON CONFLICT (transfer_id) DO NOTHING
                        RETURNING credit_status;
                        """,
                        (tx_id, idem_key, to_id, amount),
                    )
                    inserted = dst_cur.fetchone()
                    if inserted is None:
                        # Đã xử lý trước đó: kiểm tra xem đã CREDITED hay đã bị chặn CANCELLED
                        dst_cur.execute(
                            "SELECT credit_status FROM processed_credits WHERE transfer_id = %s;",
                            (tx_id,),
                        )
                        prev_status = dst_cur.fetchone()[0]
                        dst_cur.execute("COMMIT;")
                        if prev_status == "CREDITED":
                            credited_ok = True
                            break
                        last_error = "DEST_FENCED_CANCELLED"
                        break

                    dst_cur.execute(
                        """
                        UPDATE accounts
                        SET balance = balance + %s, version = version + 1, updated_at = NOW()
                        WHERE account_id = %s AND status = 'ACTIVE'
                        RETURNING balance;
                        """,
                        (amount, to_id),
                    )
                    dst_row = dst_cur.fetchone()
                    if dst_row is None:
                        dst_cur.execute("ROLLBACK;")
                        last_error = "DEST_ACCOUNT_INACTIVE_OR_MISSING"
                        # Lỗi nghiệp vụ vĩnh viễn -> chuyển thẳng sang bù trừ không cần retry thêm
                        break

                    dst_cur.execute(
                        """
                        INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
                        VALUES (%s, %s, 'CREDIT', %s, %s);
                        """,
                        (tx_id, to_id, amount, dst_row[0]),
                    )
                    dst_cur.execute("COMMIT;")
                    credited_ok = True
                    break

            except (SimulatedDestFault, psycopg.Error) as exc:
                self._safe_rollback(dst_shard)
                last_error = str(exc)
                if attempt < self.saga_max_retries:
                    retries_used += 1
                    delay = self.saga_base_backoff_s * (2 ** attempt)
                    if self.saga_jitter:
                        delay *= random.uniform(0.8, 1.2)
                    time.sleep(delay)

        # --- BƯỚC T4a: Nếu ghi có thành công -> Chuyển trạng thái sang COMPLETED ---
        if credited_ok:
            src_conn = self._get_conn(src_shard)
            with src_conn.cursor() as cur:
                cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")
                cur.execute(
                    """
                    UPDATE transfers
                    SET tx_state = 'COMPLETED', updated_at = NOW()
                    WHERE transfer_id = %s AND created_at = %s;
                    """,
                    (tx_id, tx_created_at),
                )
                cur.execute(
                    "UPDATE idempotency_keys SET tx_state = 'COMPLETED', updated_at = NOW() WHERE idempotency_key = %s;",
                    (idem_key,),
                )
                cur.execute("COMMIT;")
            return TransferResult("COMPLETED", tx_id, "SAGA", True, retries=retries_used)

        # --- BƯỚC T4b: Nếu quá giới hạn retry hoặc lỗi đích -> Thực thi Giao dịch bù trừ (COMP_CREDIT) ---
        return self._compensate_saga(
            tx_id=tx_id,
            tx_created_at=tx_created_at,
            idem_key=idem_key,
            from_id=from_id,
            to_id=to_id,
            amount=amount,
            src_shard=src_shard,
            dst_shard=dst_shard,
            retries_used=retries_used,
            reason=last_error,
        )

    def _compensate_saga(
        self,
        tx_id: str,
        tx_created_at,
        idem_key: str,
        from_id: int,
        to_id: int,
        amount: Decimal,
        src_shard: int,
        dst_shard: int,
        retries_used: int,
        reason: str,
    ) -> TransferResult:
        # 1. Đánh dấu COMPENSATING ở shard nguồn
        src_conn = self._get_conn(src_shard)
        with src_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE transfers
                SET tx_state = 'COMPENSATING', failure_reason = %s, updated_at = NOW()
                WHERE transfer_id = %s AND created_at = %s;
                """,
                (reason[:250], tx_id, tx_created_at),
            )

        # 2. Chốt chặn CANCELLED ở shard đích (nếu shard đích kết nối được) để ngăn ghi có muộn
        try:
            dst_conn = self._get_conn(dst_shard)
            with dst_conn.cursor() as dst_cur:
                dst_cur.execute(
                    """
                    INSERT INTO processed_credits (
                        transfer_id, idempotency_key, to_account_id, amount, credit_status
                    )
                    VALUES (%s, %s, %s, %s, 'CANCELLED')
                    ON CONFLICT (transfer_id) DO NOTHING;
                    """,
                    (tx_id, idem_key, to_id, amount),
                )
                dst_cur.execute(
                    "SELECT credit_status FROM processed_credits WHERE transfer_id = %s;",
                    (tx_id,),
                )
                status_row = dst_cur.fetchone()
                if status_row and status_row[0] == "CREDITED":
                    # Trường hợp gói tin ghi có thực ra đã thành công trước đó -> chốt COMPLETED!
                    with src_conn.cursor() as cur:
                        cur.execute("BEGIN;")
                        cur.execute(
                            "UPDATE transfers SET tx_state = 'COMPLETED', updated_at = NOW() WHERE transfer_id = %s AND created_at = %s;",
                            (tx_id, tx_created_at),
                        )
                        cur.execute(
                            "UPDATE idempotency_keys SET tx_state = 'COMPLETED', updated_at = NOW() WHERE idempotency_key = %s;",
                            (idem_key,),
                        )
                        cur.execute("COMMIT;")
                    return TransferResult("COMPLETED", tx_id, "SAGA", True, retries=retries_used)
        except psycopg.Error:
            self._safe_rollback(dst_shard)

        # 3. Giao dịch bù trừ hoàn tiền trên shard nguồn bằng bút toán đảo chiều COMP_CREDIT
        with src_conn.cursor() as cur:
            cur.execute("BEGIN ISOLATION LEVEL READ COMMITTED;")
            cur.execute(
                """
                UPDATE accounts
                SET balance = balance + %s, version = version + 1, updated_at = NOW()
                WHERE account_id = %s
                RETURNING balance;
                """,
                (amount, from_id),
            )
            refunded_bal = cur.fetchone()[0]
            cur.execute(
                """
                INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
                VALUES (%s, %s, 'COMP_CREDIT', %s, %s);
                """,
                (tx_id, from_id, amount, refunded_bal),
            )
            cur.execute(
                """
                UPDATE transfers
                SET tx_state = 'COMPENSATED', failure_reason = %s, updated_at = NOW()
                WHERE transfer_id = %s AND created_at = %s;
                """,
                (reason[:250], tx_id, tx_created_at),
            )
            cur.execute(
                "UPDATE idempotency_keys SET tx_state = 'COMPENSATED', updated_at = NOW() WHERE idempotency_key = %s;",
                (idem_key,),
            )
            cur.execute("COMMIT;")

        return TransferResult("COMPENSATED", tx_id, "SAGA", True, retries=retries_used, reason=reason)

    # ==========================================================================
    # Tiến trình phục hồi giao dịch treo (Recovery Worker)
    # ==========================================================================
    def recover_in_doubt_2pc(self) -> List[str]:
        """
        Quét pg_prepared_xacts trên cả 4 shard và giải quyết theo nguyên tắc Presumed Abort:
        nếu coordinator_log có bản ghi decision = 'COMMIT' thì COMMIT PREPARED, ngược lại ROLLBACK PREPARED.
        """
        actions: List[str] = []
        commit_gids = set()
        for k in range(NUM_SHARDS):
            conn = self._get_conn(k)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT gxid_source, gxid_dest FROM coordinator_log WHERE decision = 'COMMIT' AND resolved = FALSE;"
                )
                for gs, gd in cur.fetchall():
                    commit_gids.add(gs)
                    commit_gids.add(gd)

        for k in range(NUM_SHARDS):
            conn = self._get_conn(k)
            with conn.cursor() as cur:
                cur.execute("SELECT gid FROM pg_prepared_xacts;")
                gids = [r[0] for r in cur.fetchall()]
            for gid in gids:
                if gid in commit_gids:
                    conn.execute(f"COMMIT PREPARED '{gid}';")
                    actions.append(f"shard_{k}: COMMIT PREPARED {gid}")
                else:
                    conn.execute(f"ROLLBACK PREPARED '{gid}';")
                    actions.append(f"shard_{k}: ROLLBACK PREPARED {gid} (presumed abort)")
        return actions

    def recover_stuck_sagas(self, older_than_seconds: int = 5) -> List[str]:
        """Quét các lệnh Saga còn kẹt ở DEBITED / COMPENSATING và hoàn tất hoặc bù trừ."""
        actions: List[str] = []
        for k in range(NUM_SHARDS):
            conn = self._get_conn(k)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT transfer_id, idempotency_key, from_account_id, to_account_id, amount, created_at
                    FROM transfers
                    WHERE tx_strategy = 'SAGA'
                      AND tx_state IN ('DEBITED', 'COMPENSATING')
                      AND updated_at < NOW() - (%s || ' seconds')::INTERVAL;
                    """,
                    (older_than_seconds,),
                )
                stuck_rows = cur.fetchall()

            for tx_id, idem_key, from_id, to_id, amount, created_at in stuck_rows:
                dst_shard = shard_of(to_id)
                res = self._compensate_saga(
                    tx_id=str(tx_id),
                    tx_created_at=created_at,
                    idem_key=idem_key,
                    from_id=from_id,
                    to_id=to_id,
                    amount=amount,
                    src_shard=k,
                    dst_shard=dst_shard,
                    retries_used=0,
                    reason="RECOVERY_SWEEPER_COMPENSATION",
                )
                actions.append(f"shard_{k}: transfer {tx_id} -> {res.status}")
        return actions
