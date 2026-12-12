#!/usr/bin/env bash
# ==============================================================================
# Bước 4 – Kịch bản 3: Giả lập lỗi nút / gián đoạn mạng (Fault Injection)
#   (a) Tăng độ trễ RTT thêm +120ms (60ms mỗi chiều ± 15ms jitter) trong 40s
#   (b) Cô lập tạm thời nút shard-2 bằng docker pause trong 25s rồi phục hồi
# ==============================================================================
set -euo pipefail

MODE="${1:-all}"

inject_latency() {
  echo "[KB3-a] Bơm độ trễ mạng +60ms (±15ms) trên shard-1 và shard-2 (tương đương +120ms RTT) trong 40s..."
  docker exec shard-1 tc qdisc replace dev eth0 root netem delay 60ms 15ms distribution normal
  docker exec shard-2 tc qdisc replace dev eth0 root netem delay 60ms 15ms distribution normal
  sleep 40
  echo "[KB3-a] Gỡ bỏ giới hạn tc netem trên shard-1 và shard-2..."
  docker exec shard-1 tc qdisc del dev eth0 root || true
  docker exec shard-2 tc qdisc del dev eth0 root || true
  echo "[KB3-a] Hoàn tất kịch bản trễ mạng +120ms RTT."
}

inject_node_pause() {
  echo "[KB3-b] Đóng băng nút shard-2 (docker pause shard-2) trong 25s..."
  docker pause shard-2
  sleep 25
  echo "[KB3-b] Khôi phục nút shard-2 (docker unpause shard-2)..."
  docker unpause shard-2
  echo "[KB3-b] Hoàn tất kịch bản mất kết nối tạm thời nút shard-2."
}

case "${MODE}" in
  latency)
    inject_latency
    ;;
  pause)
    inject_node_pause
    ;;
  all)
    inject_latency
    sleep 5
    inject_node_pause
    ;;
  *)
    echo "Cách dùng: $0 [latency|pause|all]"
    exit 1
    ;;
esac
