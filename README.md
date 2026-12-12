# MIS03K-Nhom6-Sharding-CrossShard
Tiểu luận cuối kỳ CSDL nâng cao (MIS03K - HVNH) - Nhóm 6
# Thiết Kế Kiến Trúc Sharding Kết Hợp Partitioning Và Chiến Lược Xử Lý Giao Dịch Chuyển Tiền Xuyên Shard (Cross-Shard Transactions)

> **Tiểu luận cuối kỳ – Học phần: Cơ sở dữ liệu nâng cao (Mã học phần: MIS03K)**  
> **Đơn vị:** Khoa Sau Đại học – Học viện Ngân hàng  
> **Giảng viên hướng dẫn:** TS. Triệu Thu Hương  
> **Nhóm thực hiện:** Nhóm 6 – Lớp 29.01.PTKDA (Hà Nội, 12/2026)

🔗 **Thư mục báo cáo cuối trên google doc** *(ảnh chụp màn hình gốc độ phân giải cao, tệp log thô `.csv.gz`, lịch sử phiên bản soạn thảo Google Docs & bản PDF báo cáo)*: **[Xem tại đây](https://docs.google.com/document/d/1TxQH8Dk_loVi3rZPGbPnqirMxfIEHkspWjD5XoFacxY/edit?tab=t.0)**

---

## 1. Giới thiệu tổng quan

Kho lưu trữ này chứa toàn bộ mã nguồn, tệp cấu hình hạ tầng Docker, kịch bản SQL khởi tạo lược đồ/nạp dữ liệu/đối soát, bộ điều phối giao dịch, công cụ sinh tải và dữ liệu kết quả thực nghiệm của **Nhóm 6**, nhằm kiểm chứng thực tế các luận điểm thiết kế trong báo cáo:

1. **Kiến trúc lưu trữ phân tán hai tầng (*Shared-Nothing*):**
   - **Tầng 1 – Horizontal Sharding:** Phân mảnh ngang dữ liệu qua 4 nút PostgreSQL 16 độc lập (`shard_0` .. `shard_3`) theo hàm băm `shard_id = account_id % 4`, đồng định vị (*co-locate*) bảng tài khoản (`accounts`) với sổ cái (`ledger_entries`).
   - **Tầng 2 – Intra-Shard Range Partitioning:** Phân vùng khai báo theo tháng (`PARTITION BY RANGE (created_at)`) bên trong từng *shard* cho bảng `transfers` và `ledger_entries` nhằm tối ưu cắt tỉa phân vùng (*partition pruning*), giữ gọn chỉ mục dữ liệu nóng trong bộ đệm và hỗ trợ tách lưu trữ lạnh (`DETACH PARTITION`).
   - **Chốt chặn chống trùng lặp độc lập:** Tách bảng `idempotency_keys` và `processed_credits` không phân vùng theo thời gian để bảo đảm ràng buộc khóa duy nhất xuyên suốt các lần phát lại (*retry*).
2. **So sánh thực nghiệm các chiến lược xử lý giao dịch chuyển tiền:**
   - **Giao dịch nội Shard (`LOCAL`):** Thực thi trong một giao dịch ACID cục bộ đơn nút, khóa dòng theo thứ tự `account_id` tăng dần để triệt tiêu *deadlock* cục bộ.
   - **Chiến lược A – Cam kết mạnh đồng bộ (`2PC`):** Sử dụng `PREPARE TRANSACTION`, `COMMIT PREPARED` / `ROLLBACK PREPARED` kết hợp bảng `coordinator_log` và cơ chế thu hồi theo nguyên tắc *presumed abort*.
   - **Chiến lược B – Giao dịch bất đồng bộ có trạng thái trung gian & Bù trừ (`SAGA`):** Chuỗi giao dịch cục bộ theo máy trạng thái (`INITIATED` → `DEBITED` → `COMPLETED` | `COMPENSATING` → `COMPENSATED`), kết hợp `idempotency_key`, *retry* lũy thừa có giới hạn và bút toán hoàn tiền đảo chiều (`COMP_CREDIT`) trên sổ cái bất biến.

---

## 2. Cấu trúc thư mục mã nguồn và minh chứng

```text
MIS03K-Nhom6-Sharding-CrossShard/
├── README.md                        # Tài liệu hướng dẫn tái lập thực nghiệm & ánh xạ minh chứng nhóm
├── docker-compose.yml               # Khai báo cụm 4 container PostgreSQL 16 độc lập (shard_0..shard_3)
├── scripts/
│   ├── check_lab.sh                 # Kiểm tra trạng thái sẵn sàng (pg_isready), tham số 2PC và độ trễ RTT nền
│   └── 04_fault_injection.sh        # Kịch bản 3: Bơm độ trễ mạng (+120ms RTT với tc netem) & docker pause/unpause
├── sql/
│   ├── 01_schema.sql                # Khởi tạo bảng accounts, transfers/ledger_entries (partitioned), idempotency_keys
│   ├── 02_seed.sql                  # Nạp testbed (50.000 tài khoản, 125.000 lệnh, 250.000 bút toán/shard) + VACUUM ANALYZE
│   ├── 03_verify.sql                # Kiểm tra phân bố shard_id và EXPLAIN ANALYZE chứng minh partition pruning
│   └── 05_reconcile.sql             # Truy vấn đối soát giao dịch kẹt trung gian & kiểm tra bất biến tổng số dư sổ cái
├── router/
│   ├── requirements.txt             # Python 3 + psycopg 3
│   ├── router.py                    # Tầng định tuyến & điều phối giao dịch LOCAL, 2PC và SAGA
│   └── test_functional.py           # Kiểm thử chức năng trên 13 tài khoản mẫu, chống trùng DUPLICATE và bù trừ COMP_CREDIT
├── benchmark/
│   ├── loadgen.py                   # Bộ sinh tải đa luồng (32..256 workers), điều khiển cross_shard_ratio & hot_ratio
│   └── plot_results.py              # Tổng hợp chỉ số TPS, p50/p95/p99 và xuất biểu đồ
├── results/                         # Tệp kết quả đo thực nghiệm (.json / .csv.gz) của Kịch bản 1, 2, 3
└── evidence/                        # Ảnh chụp màn hình thực nghiệm khớp với các Hình trong Chương 3 báo cáo
    ├── step1_2_schema_seed_explain/ # Hình 3.2.1, Hình 3.2.2.a, Hình 3.2.2.b
    ├── step3_router_2pc_saga/       # Hình 3.2.3 -> Hình 3.10 (luồng LOCAL, 2PC, SAGA, DUPLICATE, COMP_CREDIT)
    └── step4_5_pgadmin_reconcile/   # Ảnh pgAdmin (pg_stat_activity, pg_prepared_xacts) & kết quả đối soát Bước 5
```

---

## 3. Hướng dẫn tái lập thực nghiệm (5 Bước theo Chương 3)

### Yêu cầu môi trường
- **Docker** & **Docker Compose v2+**
- **Python 3.10+** (thư viện `psycopg[binary]>=3.1`)
- Công cụ dòng lệnh `psql` (PostgreSQL client) và quyền `sudo tc` (trên Linux host/container khi chạy kịch bản bơm trễ mạng).

### Bước 1: Khởi động cụm 4 Shard và tạo lược đồ Sharding + Partitioning
```bash
docker compose up -d
bash scripts/check_lab.sh

# Khởi tạo lược đồ trên từng shard (k = 0..3)
for k in 0 1 2 3; do
  psql -h localhost -p $((5432 + k)) -U lab_user -d bank_shard_${k} -v shard_id=${k} -f sql/01_schema.sql
done
```

### Bước 2: Nạp bộ dữ liệu kiểm thử (200.000 tài khoản) và kiểm chứng Partition Pruning
```bash
for k in 0 1 2 3; do
  psql -h localhost -p $((5432 + k)) -U lab_user -d bank_shard_${k} -v k=${k} -f sql/02_seed.sql
done

# Kiểm tra số lượng bản ghi và EXPLAIN ANALYZE partition pruning trên shard_1
psql -h localhost -p 5433 -U lab_user -d bank_shard_1 -f sql/03_verify.sql
```

### Bước 3: Khởi chạy tầng Router / Coordinator và kiểm thử chức năng
```bash
pip install -r router/requirements.txt
python3 router/test_functional.py
```

### Bước 4: Thực thi 3 kịch bản Benchmark & Bơm lỗi sự cố
```bash
# Kịch bản 1: Thay đổi tỷ lệ giao dịch xuyên shard (0%, 20%, 50%, 80%) ở 128 luồng
for ratio in 0.0 0.2 0.5 0.8; do
  python3 benchmark/loadgen.py --concurrency 128 --strategy SAGA --cross-shard-ratio ${ratio} \
    --warmup 30 --duration 120 --out results/kb1_saga_128c_x${ratio}_run1.json
done

# Kịch bản 2: So sánh Chiến lược A (2PC) vs. Chiến lược B (SAGA) ở 256 luồng & tài khoản nóng (hot account)
python3 benchmark/loadgen.py --concurrency 256 --strategy 2PC  --cross-shard-ratio 0.50 --hot-ratio 0.20 --hot-accounts 5 --warmup 30 --duration 120 --out results/kb2_2pc_256c_hot.json
python3 benchmark/loadgen.py --concurrency 256 --strategy SAGA --cross-shard-ratio 0.50 --hot-ratio 0.20 --hot-accounts 5 --warmup 30 --duration 120 --out results/kb2_saga_256c_hot.json

# Kịch bản 3: Bơm độ trễ mạng (+120ms RTT) và giả lập ngắt kết nối shard-2 giữa chừng
bash scripts/04_fault_injection.sh
```

### Bước 5: Chạy truy vấn đối soát trạng thái và bảo toàn tổng số dư sổ cái
```bash
for k in 0 1 2 3; do
  echo "=== Đối soát shard_${k} ==="
  psql -h localhost -p $((5432 + k)) -U lab_user -d bank_shard_${k} -f sql/05_reconcile.sql
done
```
*(Hệ thống hội tụ đúng khi cả hai truy vấn rà lệnh kẹt quá ngưỡng và kiểm tra chênh lệch số dư so với biến động sổ cái đều trả về `(0 rows)` trên cả 4 shard).*

---
