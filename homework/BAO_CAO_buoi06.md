# Báo cáo bài tập buổi 06 — Observability & Xử lý sự cố

## 1. Hệ sinh thái giám sát

```text
analytics:9108 ──┐
lag-exporter:9110 ├──> Prometheus:9090 ──> Grafana:3000 (dashboard provisioned)
kafka exporter  ──┘
```

- `prometheus` scrape `analytics:9108` và `lag-exporter:9110`, nạp kèm
  `alert_rules.yml`.
- `grafana` nhận datasource + dashboard qua provisioning, không cấu hình tay.
- `lag-exporter` đọc commit offset của group `realtime-analytics-v1` và high
  watermark của từng partition để tính lag.

Kiểm tra cấu hình:

```text
$ promtool check config /etc/prometheus/prometheus.yml
SUCCESS: 1 rule files found
SUCCESS: /etc/prometheus/prometheus.yml is valid prometheus config file syntax

$ promtool check rules /etc/prometheus/alert_rules.yml
SUCCESS: 2 rules found
```

## 2. Dashboard

Dashboard **E-Commerce Pipeline Observability** gồm 4 nhóm chỉ số: Service
Health, Kafka Consumer Lag theo partition, Throughput (accepted/quarantined),
và đường lag theo thời gian.

![Grafana dashboard](evidence/lesson6_grafana_dashboard.png)

## 3. Kịch bản sự cố

1. Phát baseline 80 sự kiện (`--run-id m6b3-baseline`), lag về `0`.
2. Dừng `analytics`, phát tiếp 100 sự kiện (`--run-id m6b3-incident`).
   - `up{job="analytics"}` = `0` (Service Health đỏ).
   - `sum(bk_kafka_consumer_lag_records{group="realtime-analytics-v1"})` = `100`,
     đúng bằng số sự kiện còn nằm trong Kafka.
3. Khởi động lại `analytics`, consumer đọc tiếp từ offset đã commit; lag giảm
   dần và về `0`.
4. Nghiệm thu dữ liệu trong SQLite:

```text
$ docker compose exec analytics python -m src.monitoring.verify_run \
    --run-id m6b3-incident --expected 100

--- VERIFICATION RESULT FOR RUN: m6b3-incident ---
Database: /data/realtime_analytics.db
Expected distinct events: 100
Actual distinct events:   100
STATUS: PASSED (Exact match! Pipeline successfully caught up without loss or logic duplicates)
```

Toàn bộ luồng sự cố — phát hiện lag, phục hồi, xác thực không mất/không lặp dữ liệu:

![Monitoring và E2E verification](evidence/lesson6_monitoring_e2e.png)
