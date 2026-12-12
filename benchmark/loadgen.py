#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Bước 4: Bộ sinh tải vòng kín đa tiến trình x đa luồng (benchmark/loadgen.py).
- Chia tổng số luồng (--concurrency) cho nhiều tiến trình (--processes 12) để tránh nghẽn GIL.
- Mỗi luồng client giữ sẵn 4 kết nối tới 4 shard (lock_timeout = 1000ms) và gửi giao dịch
  tiếp theo ngay khi giao dịch trước hoàn tất (closed-loop).
- Sinh cặp tài khoản theo --cross-shard-ratio và --hot-ratio (5 tài khoản nóng: 4, 5, 6, 7, 8).
- Gồm giai đoạn --warmup (mặc định 30s) và giai đoạn đo chính thức --duration (mặc định 120s).
- Xuất tệp tổng hợp <out>.json và dữ liệu thô từng giao dịch <out>.csv.gz.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import multiprocessing as mp
import os
import random
import sys
import threading
import time
import uuid
from typing import Any, Dict, List, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from router.router import NUM_SHARDS, ShardRouter, shard_of

ACCOUNTS_PER_SHARD = 50_000
HOT_ACCOUNT_POOL = [4, 5, 6, 7, 8]  # Lần lượt thuộc shard 0, 1, 2, 3, 0


def pick_random_account_in_shard(rng: random.Random, shard_id: int, exclude: int = -1) -> int:
    while True:
        idx = rng.randint(0, ACCOUNTS_PER_SHARD - 1)
        acc_id = idx * NUM_SHARDS + shard_id + 4
        if acc_id != exclude:
            return acc_id


def generate_account_pair(
    rng: random.Random,
    cross_shard_ratio: float,
    hot_ratio: float,
    hot_accounts: int,
) -> Tuple[int, int]:
    want_cross = rng.random() < cross_shard_ratio
    use_hot = hot_ratio > 0.0 and (rng.random() < hot_ratio)

    if use_hot:
        hot_pool = HOT_ACCOUNT_POOL[: max(1, min(hot_accounts, len(HOT_ACCOUNT_POOL)))]
        hot_acc = rng.choice(hot_pool)
        hot_shard = shard_of(hot_acc)

        if want_cross:
            other_shards = [s for s in range(NUM_SHARDS) if s != hot_shard]
            other_shard = rng.choice(other_shards)
            other_acc = pick_random_account_in_shard(rng, other_shard, exclude=hot_acc)
        else:
            other_acc = pick_random_account_in_shard(rng, hot_shard, exclude=hot_acc)

        # Chiều chuyển tiền 50/50 (tài khoản nóng là nguồn hoặc đích)
        return (hot_acc, other_acc) if rng.random() < 0.5 else (other_acc, hot_acc)

    src_shard = rng.randint(0, NUM_SHARDS - 1)
    from_acc = pick_random_account_in_shard(rng, src_shard)
    if want_cross:
        other_shards = [s for s in range(NUM_SHARDS) if s != src_shard]
        dst_shard = rng.choice(other_shards)
        to_acc = pick_random_account_in_shard(rng, dst_shard, exclude=from_acc)
    else:
        to_acc = pick_random_account_in_shard(rng, src_shard, exclude=from_acc)
    return from_acc, to_acc


def _worker_process(
    proc_idx: int,
    num_threads: int,
    args_dict: Dict[str, Any],
    start_ts: float,
    measure_start_ts: float,
    end_ts: float,
    out_queue: mp.Queue,
) -> None:
    records: List[Tuple[float, float, str, str, int]] = []
    rec_lock = threading.Lock()
    run_tag = uuid.uuid4().hex[:8]

    def thread_loop(tid: int) -> None:
        rng = random.Random((args_dict["seed"] * 100_003) + (proc_idx * 1_009) + tid)
        router = ShardRouter(
            lock_timeout_ms=1000,
            saga_max_retries=3,
            saga_base_backoff_s=0.01,  # ~10ms, 20ms, 40ms kèm jitter trong benchmark
            saga_jitter=True,
        )
        local_buf: List[Tuple[float, float, str, str, int]] = []
        seq = 0
        try:
            while True:
                now = time.time()
                if now >= end_ts:
                    break
                if now < start_ts:
                    time.sleep(max(0.0, start_ts - now))

                from_acc, to_acc = generate_account_pair(
                    rng,
                    args_dict["cross_shard_ratio"],
                    args_dict["hot_ratio"],
                    args_dict["hot_accounts"],
                )
                amount = rng.randint(1, 100) * 10_000  # 10.000 .. 1.000.000 VND
                seq += 1
                idem_key = f"LG-{run_tag}-P{proc_idx}-T{tid}-{seq}"

                t0 = time.perf_counter()
                res = router.transfer(
                    from_account_id=from_acc,
                    to_account_id=to_acc,
                    amount=amount,
                    idempotency_key=idem_key,
                    strategy=args_dict["strategy"],
                )
                t_done = time.time()
                latency_ms = (time.perf_counter() - t0) * 1000.0

                # Chỉ ghi nhận giao dịch kết thúc trong cửa sổ đo chính thức [measure_start_ts, end_ts]
                if measure_start_ts <= t_done <= end_ts:
                    tx_kind = "CROSS" if res.is_cross_shard else "LOCAL"
                    local_buf.append((t_done, round(latency_ms, 3), res.status, tx_kind, res.retries))
        finally:
            router.close()
            with rec_lock:
                records.extend(local_buf)

    threads = [threading.Thread(target=thread_loop, args=(t,), daemon=True) for t in range(num_threads)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()

    out_queue.put(records)


def percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, math.ceil((pct / 100.0) * len(sorted_vals)) - 1))
    return round(sorted_vals[idx], 1)


def main() -> None:
    parser = argparse.ArgumentParser(description="MIS03K Nhóm 6 – Closed-loop Multi-process Sharding LoadGen")
    parser.add_argument("--concurrency", type=int, default=128)
    parser.add_argument("--processes", type=int, default=12)
    parser.add_argument("--strategy", type=str, choices=["2PC", "SAGA"], default="SAGA")
    parser.add_argument("--cross-shard-ratio", type=float, default=0.5)
    parser.add_argument("--hot-ratio", type=float, default=0.0)
    parser.add_argument("--hot-accounts", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=30)
    parser.add_argument("--duration", type=int, default=120)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--out", type=str, required=True, help="Tiền tố đường dẫn xuất kết quả (không cần đuôi .json)")
    args = parser.parse_args()

    out_prefix = args.out[:-5] if args.out.endswith(".json") else args.out
    os.makedirs(os.path.dirname(os.path.abspath(out_prefix)), exist_ok=True)

    num_procs = min(args.processes, args.concurrency)
    base_threads = args.concurrency // num_procs
    remainder = args.concurrency % num_procs
    thread_counts = [base_threads + (1 if i < remainder else 0) for i in range(num_procs)]

    start_ts = time.time() + 1.0
    measure_start_ts = start_ts + args.warmup
    end_ts = measure_start_ts + args.duration

    print(
        f"[LoadGen] strategy={args.strategy} | concurrency={args.concurrency} ({num_procs} procs) | "
        f"cross_shard={args.cross_shard_ratio:.2f} | hot_ratio={args.hot_ratio:.2f} | "
        f"warmup={args.warmup}s | duration={args.duration}s"
    )

    q: mp.Queue = mp.Queue()
    args_dict = vars(args)
    procs = [
        mp.Process(
            target=_worker_process,
            args=(i, thread_counts[i], args_dict, start_ts, measure_start_ts, end_ts, q),
        )
        for i in range(num_procs)
    ]
    for p in procs:
        p.start()

    all_records: List[Tuple[float, float, str, str, int]] = []
    for _ in procs:
        all_records.extend(q.get())
    for p in procs:
        p.join()

    all_records.sort(key=lambda r: r[0])

    total_sent = len(all_records)
    completed = [r for r in all_records if r[2] == "COMPLETED"]
    aborted = [r for r in all_records if r[2] in ("ABORTED", "FAILED")]
    compensated = [r for r in all_records if r[2] == "COMPENSATED"]
    cross_txs = [r for r in all_records if r[3] == "CROSS"]
    retried_txs = [r for r in all_records if r[4] > 0]

    comp_latencies = sorted(r[1] for r in completed)
    tps = round(len(completed) / float(args.duration), 1) if args.duration > 0 else 0.0

    summary = {
        "config": {
            "concurrency": args.concurrency,
            "processes": num_procs,
            "strategy": args.strategy,
            "cross_shard_ratio_target": args.cross_shard_ratio,
            "hot_ratio": args.hot_ratio,
            "hot_accounts": args.hot_accounts,
            "warmup_s": args.warmup,
            "duration_s": args.duration,
            "seed": args.seed,
        },
        "metrics": {
            "tps": tps,
            "completed_tx": len(completed),
            "total_tx": total_sent,
            "aborted_tx": len(aborted),
            "compensated_tx": len(compensated),
            "retried_tx": len(retried_txs),
            "actual_cross_shard_pct": round(100.0 * len(cross_txs) / total_sent, 1) if total_sent else 0.0,
            "completion_rate_pct": round(100.0 * len(completed) / total_sent, 2) if total_sent else 0.0,
            "abort_or_compensated_pct": round(100.0 * (len(aborted) + len(compensated)) / total_sent, 2)
            if total_sent
            else 0.0,
            "p50_ms": percentile(comp_latencies, 50),
            "p95_ms": percentile(comp_latencies, 95),
            "p99_ms": percentile(comp_latencies, 99),
        },
    }

    json_path = f"{out_prefix}.json"
    csv_gz_path = f"{out_prefix}.csv.gz"

    with open(json_path, "w", encoding="utf-8") as jf:
        json.dump(summary, jf, indent=2, ensure_ascii=False)

    with gzip.open(csv_gz_path, "wt", encoding="utf-8", newline="") as gz:
        writer = csv.writer(gz)
        writer.writerow(["timestamp", "latency_ms", "status", "tx_kind", "retries"])
        writer.writerows(all_records)

    print(f"[Done] TPS={tps} | p50={summary['metrics']['p50_ms']}ms | p95={summary['metrics']['p95_ms']}ms | p99={summary['metrics']['p99_ms']}ms")
    print(f"       JSON -> {json_path} | Raw CSV -> {csv_gz_path}")


if __name__ == "__main__":
    main()
