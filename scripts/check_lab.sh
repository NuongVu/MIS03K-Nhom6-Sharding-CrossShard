#!/usr/bin/env bash
# ==============================================================================
# Bước 1: Kiểm tra trạng thái sẵn sàng của 4 nút shard_0..shard_3,
# phiên bản PostgreSQL, tham số max_prepared_transactions và độ trễ RTT (200 SELECT 1)
# ==============================================================================
set -euo pipefail

PGUSER="${PGUSER:-lab_user}"
PGPASSWORD="${PGPASSWORD:-lab_password}"
PGHOST="${PGHOST:-127.0.0.1}"
BASE_PORT="${BASE_PORT:-5430}"
export PGPASSWORD

echo "========================================================================"
echo " KIỂM TRA MÔI TRƯỜNG LAB 4 SHARD POSTGRESQL 16 (SHARED-NOTHING)"
echo "========================================================================"

for k in 0 1 2 3; do
  PORT=$((BASE_PORT + k))
  DB="bank_shard_${k}"
  echo ""
  echo "--- [shard_${k}] ${PGHOST}:${PORT}/${DB} ---"

  pg_isready -h "${PGHOST}" -p "${PORT}" -U "${PGUSER}" -d "${DB}"

  VERSION=$(psql -h "${PGHOST}" -p "${PORT}" -U "${PGUSER}" -d "${DB}" -Atc "SHOW server_version;")
  MAX_PREP=$(psql -h "${PGHOST}" -p "${PORT}" -U "${PGUSER}" -d "${DB}" -Atc "SHOW max_prepared_transactions;")
  SHARED_BUF=$(psql -h "${PGHOST}" -p "${PORT}" -U "${PGUSER}" -d "${DB}" -Atc "SHOW shared_buffers;")

  echo "  server_version            = ${VERSION}"
  echo "  max_prepared_transactions = ${MAX_PREP}"
  echo "  shared_buffers            = ${SHARED_BUF}"

  # Đo RTT trung bình của 200 truy vấn SELECT 1 liên tiếp
  RTT_MS=$(python3 - "${PGHOST}" "${PORT}" "${DB}" "${PGUSER}" "${PGPASSWORD}" <<'PY'
import sys, time
try:
    import psycopg
    host, port, db, user, pwd = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
    with psycopg.connect(host=host, port=port, dbname=db, user=user, password=pwd) as conn:
        with conn.cursor() as cur:
            samples = []
            for _ in range(200):
                t0 = time.perf_counter()
                cur.execute("SELECT 1;")
                cur.fetchone()
                samples.append((time.perf_counter() - t0) * 1000.0)
    samples.sort()
    avg_ms = sum(samples) / len(samples)
    print(f"min={samples[0]:.3f} ms | avg={avg_ms:.3f} ms | p95={samples[int(0.95*len(samples))]:.3f} ms | max={samples[-1]:.3f} ms")
except Exception as exc:
    print(f"(Bỏ qua đo psycopg RTT: {exc})")
PY
  )
  echo "  RTT (200 x SELECT 1)      = ${RTT_MS}"
done

echo ""
echo "[OK] Cả 4 shard đã sẵn sàng cho thực nghiệm Sharding + Partitioning."
