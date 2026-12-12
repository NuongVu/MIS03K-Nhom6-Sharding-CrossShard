#!/usr/bin/env bash
# ==============================================================================
# Bước 4: Tự động hóa CHECKPOINT trên 4 shard và chạy toàn bộ 8 cấu hình
#         Kịch bản 1 (4 mức tỷ lệ xuyên shard) và Kịch bản 2 (4 tổ hợp 2PC vs Saga)
# ==============================================================================
set -euo pipefail

PGUSER="${PGUSER:-lab_user}"
PGPASSWORD="${PGPASSWORD:-lab_password}"
PGHOST="${PGHOST:-127.0.0.1}"
BASE_PORT="${BASE_PORT:-5430}"
export PGPASSWORD

checkpoint_all() {
  echo "--- Thực hiện CHECKPOINT trên cả 4 shard trước lượt đo ---"
  for k in 0 1 2 3; do
    psql -h "${PGHOST}" -p "$((BASE_PORT + k))" -U "${PGUSER}" -d "bank_shard_${k}" -c "CHECKPOINT;" >/dev/null
  done
}

# 1. Kịch bản 1: 128 luồng, Chiến lược B (SAGA), tỷ lệ xuyên shard 0%, 20%, 50%, 80%
for entry in "0.0:x0" "0.2:x20" "0.5:x50" "0.8:x80"; do
  RATIO="${entry%%:*}"
  TAG="${entry##*:}"
  checkpoint_all
  python3 benchmark/loadgen.py \
    --concurrency 128 --strategy SAGA --cross-shard-ratio "${RATIO}" \
    --warmup 30 --duration 120 --seed 1 \
    --out "results/kb1_saga_128c_${TAG}_run1"
done

# 2. Kịch bản 2a: 256 luồng, 50% xuyên shard, tranh chấp thấp (hot-ratio = 0.0)
for STRAT in 2PC SAGA; do
  LOWER=$(echo "${STRAT}" | tr '[:upper:]' '[:lower:]')
  checkpoint_all
  python3 benchmark/loadgen.py \
    --concurrency 256 --strategy "${STRAT}" --cross-shard-ratio 0.5 \
    --hot-ratio 0.0 --warmup 30 --duration 120 --seed 1 \
    --out "results/kb2_${LOWER}_256c_low_run1"
done

# 3. Kịch bản 2b: 256 luồng, 50% xuyên shard, tranh chấp cao (20% tải dồn vào 5 tài khoản nóng)
for STRAT in 2PC SAGA; do
  LOWER=$(echo "${STRAT}" | tr '[:upper:]' '[:lower:]')
  checkpoint_all
  python3 benchmark/loadgen.py \
    --concurrency 256 --strategy "${STRAT}" --cross-shard-ratio 0.5 \
    --hot-ratio 0.2 --hot-accounts 5 --warmup 30 --duration 120 --seed 1 \
    --out "results/kb2_${LOWER}_256c_hot_run1"
done

echo "[OK] Hoàn tất toàn bộ 8 cấu hình đo Kịch bản 1 và Kịch bản 2."
