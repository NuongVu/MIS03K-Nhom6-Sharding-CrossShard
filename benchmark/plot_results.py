#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Vẽ biểu đồ tổng hợp kết quả Kịch bản 1 và Kịch bản 2 từ các tệp JSON trong thư mục results/
(Xuất ra evidence/fig_kb1_cross_shard.png và evidence/fig_kb2_2pc_vs_saga.png).
"""

from __future__ import annotations

import json
import os
import matplotlib.pyplot as plt


def load_json(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def plot_kb1(results_dir: str, out_dir: str) -> None:
    tags = [("x0", "0%"), ("x20", "20%"), ("x50", "50%"), ("x80", "80%")]
    labels, tps, p50, p95, p99 = [], [], [], [], []
    for tag, label in tags:
        data = load_json(os.path.join(results_dir, f"kb1_saga_128c_{tag}_run1.json"))["metrics"]
        labels.append(label)
        tps.append(data["tps"])
        p50.append(data["p50_ms"])
        p95.append(data["p95_ms"])
        p99.append(data["p99_ms"])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    ax1.bar(labels, tps, width=0.5)
    ax1.set_title("(a) Thông lượng TPS theo tỷ lệ xuyên shard")
    ax1.set_xlabel("Tỷ lệ giao dịch xuyên shard")
    ax1.set_ylabel("TPS (giao dịch hoàn tất / giây)")
    for i, v in enumerate(tps):
        ax1.text(i, v + 15, f"{v:.1f}", ha="center", fontsize=9)

    ax2.plot(labels, p50, marker="o", label="p50")
    ax2.plot(labels, p95, marker="s", label="p95")
    ax2.plot(labels, p99, marker="^", label="p99")
    ax2.set_title("(b) Độ trễ p50 / p95 / p99 (ms)")
    ax2.set_xlabel("Tỷ lệ giao dịch xuyên shard")
    ax2.set_ylabel("Độ trễ (ms)")
    ax2.legend()
    ax2.grid(True, linestyle="--", alpha=0.5)

    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "fig_kb1_cross_shard.png"), dpi=160)
    plt.close(fig)


def plot_kb2(results_dir: str, out_dir: str) -> None:
    files = [
        ("kb2_2pc_256c_low_run1.json", "2PC (Low)"),
        ("kb2_saga_256c_low_run1.json", "Saga (Low)"),
        ("kb2_2pc_256c_hot_run1.json", "2PC (Hot)"),
        ("kb2_saga_256c_hot_run1.json", "Saga (Hot)"),
    ]
    labels, tps, p99 = [], [], []
    for fn, lbl in files:
        m = load_json(os.path.join(results_dir, fn))["metrics"]
        labels.append(lbl)
        tps.append(m["tps"])
        p99.append(m["p99_ms"])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    ax1.bar(labels, tps, width=0.5)
    ax1.set_title("(a) So sánh TPS ở 256 luồng (Low vs. Hot Account)")
    ax1.set_ylabel("TPS")
    for i, v in enumerate(tps):
        ax1.text(i, v + 10, f"{v:.1f}", ha="center", fontsize=9)

    ax2.bar(labels, p99, width=0.5)
    ax2.set_title("(b) So sánh độ trễ đuôi p99 (ms)")
    ax2.set_ylabel("p99 Latency (ms)")
    for i, v in enumerate(p99):
        ax2.text(i, v + 80, f"{v:.1f}", ha="center", fontsize=9)

    plt.tight_layout()
    plt.savefig(os.path.join(out_dir, "fig_kb2_2pc_vs_saga.png"), dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    res_dir = os.path.join(root, "results")
    ev_dir = os.path.join(root, "evidence")
    os.makedirs(ev_dir, exist_ok=True)
    plot_kb1(res_dir, ev_dir)
    plot_kb2(res_dir, ev_dir)
    print("[OK] Đã xuất biểu đồ vào thư mục evidence/.")
