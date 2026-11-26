# Báo cáo bài tập buổi 01 — Kafka KRaft & Data Contract

## 1. Môi trường

- macOS (Docker Desktop), Apache Kafka 4.4.0 chạy KRaft, không Zookeeper
- Thư mục làm việc: `bk-fintech-realtime-platform-starter/`

## 2. Khởi động hạ tầng

```bash
docker compose up -d kafka init-topics
```

Kết quả: container `kafka` **healthy**, `kafka-init-topics` chạy xong và thoát mã 0, đã tạo 6 topic.

## 3. Kiểm tra danh sách topic

Lệnh:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Output:

```text
customer-activity-events
lab3-activity-events
lab3-order-events
lab6-activity-events
lab6-order-events
order-events
```

Hai topic yêu cầu `order-events` và `customer-activity-events` đều đã tồn tại.

![Danh sách topic](evidence/01_topics_list.png)

Thông tin phân vùng của `order-events`: 3 partition, replication factor 1.

```text
Topic: order-events  PartitionCount: 3  ReplicationFactor: 1
	Partition: 0  Leader: 1  Replicas: 1  Isr: 1
	Partition: 1  Leader: 1  Replicas: 1  Isr: 1
	Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

![Describe topic và trạng thái container](evidence/03_topic_describe_and_ps.png)

## 4. Gửi bản ghi có key `ORD-1001`

Dùng dữ liệu từ `fixtures/events/valid_order.json`, producer tách key bằng `|`:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic order-events \
  --property parse.key=true --property "key.separator=|"
```

Bản ghi đã gửi:

```text
ORD-1001|{"event_id":"evt-order-001","event_type":"OrderCreated","event_version":1,"event_time":"2026-11-02T10:00:05Z","source":"order-simulator","order_id":"ORD-1001","customer_id":"CUS-001","items":[{"product_id":"P-101","quantity":2,"unit_price":150000}],"total_amount":300000,"currency":"VND"}
```

## 5. Đọc lại bản ghi

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic order-events --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Output:

```text
Partition:1	Offset:0	ORD-1001	{"event_id":"evt-order-001","event_type":"OrderCreated","event_version":1,"event_time":"2026-11-02T10:00:05Z","source":"order-simulator","order_id":"ORD-1001","customer_id":"CUS-001","items":[{"product_id":"P-101","quantity":2,"unit_price":150000}],"total_amount":300000,"currency":"VND"}
Processed a total of 1 messages
```

Bản ghi có key `ORD-1001` rơi vào **partition 1**, **offset 0** — key được hash để chọn partition nên các record cùng `order_id` sẽ luôn vào cùng một partition, giữ đúng thứ tự.

![Đọc bản ghi hiển thị Key, Partition, Offset](evidence/02_consume_key_partition_offset.png)

## 6. Nhận xét Data Contract

- `order_created.schema.json`: bắt buộc đủ 10 field, `additionalProperties: false`, `event_type` cố định `OrderCreated`, `event_version = 1`, `total_amount >= 0`, `currency = VND`, mỗi item phải có `quantity >= 1` và `unit_price >= 0`.
- `product_viewed.schema.json`: bắt buộc 8 field, `device_type` chỉ nhận `mobile | desktop | tablet`.
- Bản ghi mẫu `evt-order-001` khớp hoàn toàn với contract: đúng `event_type`, đủ field, `total_amount = 2 × 150000 = 300000`, tiền tệ VND.

## 7. Dọn dẹp

```bash
docker compose down
```
