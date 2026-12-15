# Báo cáo bài tập buổi 04 — Container hóa bằng Docker Compose

## 1. Dockerfile

- Multi-stage: `builder` (python:3.12-slim, cài build-essential + requirements vào `/install`) → `runner` (python:3.12-slim).
- Runtime chỉ copy site-packages từ builder, không mang theo compiler.
- Tạo user `appuser` (uid 1000) / group `appgroup`, `chown` thư mục `/data` và `/app`.
- `USER appuser` trước khi chạy, không dùng root.
- `PYTHONDONTWRITEBYTECODE=1`, `PYTHONUNBUFFERED=1`, `PYTHONPATH=/app`.

Kiểm tra user thực tế trong container:

```text
$ docker compose exec analytics id
uid=1000(appuser) gid=1000(appgroup) groups=1000(appgroup)
```

## 2. Compose

- `analytics` và `dashboard` build chung image từ context hiện tại, mount named volume `analytics-data` vào `/data` (analytics ghi, dashboard đọc `:ro`).
- `dashboard` map `127.0.0.1:8501:8501`, phụ thuộc `analytics`.
- `kafka` + `kafka-init-topics` chạy KRaft, healthcheck sẵn sàng trước khi analytics subscribe.
- `publisher` chạy một lần để bơm fixture vào topic.

## 3. Kết quả kiểm thử

```text
$ docker compose config -q
CONFIG_OK
```

Build thành công cả 2 image:

```text
Image module3-kafka-analytics Built
Image module3-kafka-dashboard Built
```

Trạng thái cụm:

```text
NAME           SERVICE     STATUS                    PORTS
de-analytics   analytics   Up 26 seconds             127.0.0.1:9108->9108/tcp
de-dashboard   dashboard   Up 26 seconds             127.0.0.1:8501->8501/tcp
kafka          kafka       Up 43 seconds (healthy)   0.0.0.0:9092->9092/tcp
```

Dashboard phản hồi:

```text
$ curl -s -o /dev/null -w '%{http_code}' http://localhost:8501/
200
```

Log analytics xác nhận consumer đã subscribe:

```text
Prometheus metrics server started on port 9108
Analytics consumer subscribed to ['order-events', 'customer-activity-events'] (group 'realtime-analytics-v1'). Listening...
```

![Build và trạng thái container](evidence/lesson4_build_and_ps.png)
