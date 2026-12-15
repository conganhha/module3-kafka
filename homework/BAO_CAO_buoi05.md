# Báo cáo bài tập buổi 05 — Data Lake (S3) & Data Warehouse (ClickHouse)

## 1. Kiến trúc luồng lưu trữ

```text
Kafka (lab6-order-events, lab6-activity-events)
        │  raw_archiver (consumer group raw-archiver-m6b2-v1)
        ▼
SeaweedFS S3 (bucket ecommerce-raw)
        │  warehouse_loader (batch scan)
        ▼
ClickHouse analytics.orders / analytics.product_views (ReplacingMergeTree)
```

- Archiver đọc từng message, build key xác định rồi PUT object kèm metadata
  `kafka-topic`, `kafka-partition`, `kafka-offset`.
- Loader quét prefix `raw/`, đọc lại object, validate schema theo `event_type`,
  insert theo batch vào ClickHouse.

## 2. Quy ước S3 key

`src/archiver/s3_keys.py` triển khai `build_s3_key`:

```text
raw/topic=<topic>/dt=<YYYY-MM-DD>/partition=<partition>/offset=<20 chữ số>.json
```

- `offset` zero-pad 20 ký tự để thứ tự từ điển trùng thứ tự số.
- `event_time` được parse rồi đổi về UTC trước khi lấy ngày, nên cùng một sự kiện
  luôn rơi vào cùng một partition path dù offset chạy lại.
- Timestamp thiếu hoặc sai định dạng → đưa vào `raw/invalid/topic=.../partition=...`
  để không làm hỏng nhánh dữ liệu hợp lệ.

## 3. Nạp dữ liệu vào ClickHouse

`src/warehouse/load_events.py`:

- Pagination `list_objects_v2` theo prefix, bỏ qua object không phải `.json`.
- `deserialize_event` + `validate_order_created` / `validate_product_viewed`;
  object lỗi bị đếm vào `skipped`, không chặn cả batch.
- Metadata Kafka được lưu kèm bảng để truy vết ngược về topic/partition/offset.
- Insert một lần cho mỗi bảng, in `LOAD SUMMARY`.

Hai bảng dùng `ReplacingMergeTree` với khóa sắp xếp theo `event_id`, nên nạp lại
cùng object (hoặc archive lại cùng message) không nhân đôi kết quả khi đọc `FINAL`.

## 4. Kết quả kiểm thử

Unit test S3 key:

```text
tests/unit/test_s3_keys.py::test_build_s3_key_valid PASSED
tests/unit/test_s3_keys.py::test_build_s3_key_invalid_time PASSED
2 passed
```

Luồng end-to-end: archiver ghi 7 object (3 order + 4 view), loader nạp thành công,
ClickHouse trả về đúng số liệu. Lần chạy thứ hai nạp thêm 6 order + 8 view vào bảng
vật lý (tổng 6/8 dòng), nhưng truy vấn `FINAL` vẫn chỉ còn 3 order / GMV 549.000
và 4 view — xác nhận cơ chế dedup của `ReplacingMergeTree` hoạt động đúng.

![Pipeline S3 → ClickHouse](evidence/lesson5_storage_pipeline.png)
