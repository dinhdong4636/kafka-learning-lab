# Scenario 1: Event Sourcing với Kafka

## Bài toán

Bạn đang xây dựng hệ thống e-commerce. Thay vì lưu "trạng thái hiện tại" của order trong database, bạn muốn lưu **mọi sự kiện** đã xảy ra với order đó — đây là **Event Sourcing**.

```
Traditional (State-based):
  orders table:
    | id  | status   | amount | updated_at          |
    |-----|----------|--------|---------------------|
    | 001 | shipped  | 99.9   | 2024-01-15 10:45:00 |
  
  → Biết TRẠNG THÁI HIỆN TẠI, mất lịch sử

Event Sourcing (Event-based):
  Topic "order-events":
    { id:001, event:"created",  amount:99.9, at:"10:30" }
    { id:001, event:"paid",     method:"card",  at:"10:32" }
    { id:001, event:"packed",   warehouse:"HN", at:"10:40" }
    { id:001, event:"shipped",  tracking:"VN123", at:"10:45" }
  
  → Biết TOÀN BỘ LỊCH SỬ, có thể rebuild state bất kỳ lúc nào
```

## Lý thuyết: Event Sourcing + CQRS

```
Command Side (Write):
  User → [Place Order Command] → Order Service
         → Validate
         → Emit "OrderCreated" event → Kafka

Query Side (Read):
  Kafka → [Order Projection Consumer] → Read DB (view)
         → [Inventory Consumer]        → Inventory DB
         → [Notification Consumer]     → Email queue
  
  User → [Get Order Status] → Read DB (fast query)
```

**Lợi ích:**
- **Audit log** hoàn toàn — biết ai làm gì, khi nào
- **Time travel** — rebuild state tại bất kỳ thời điểm nào
- **Multiple views** — cùng events, nhiều read models khác nhau
- **Event replay** — fix bug bằng cách replay events với logic mới

## Thực hành

### 1. Khởi động môi trường

```bash
cd docker/single-broker
docker compose up -d

# Đợi Kafka sẵn sàng
docker compose logs -f kafka | grep "started"
```

### 2. Tạo topic

```bash
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic order-events \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=604800000  # 7 ngày
```

### 3. Simulate events

```bash
# Tạo order events theo thứ tự cho order-001
# Key = order_id để đảm bảo ordering per order

# Event 1: Order Created
echo '{"order_id":"001","event":"order_created","customer_id":"cust-123","items":[{"sku":"SKU-A","qty":2,"price":49.95}],"total":99.9,"timestamp":"2024-01-15T10:30:00Z"}' | \
  docker exec -i kafka kafka-console-producer.sh \
    --bootstrap-server localhost:9092 \
    --topic order-events \
    --property "key.separator=:" \
    --property "parse.key=true" \
    --property "key.serializer=org.apache.kafka.common.serialization.StringSerializer" <<< "001:$(cat)"

# Cách đơn giản hơn — gửi nhiều events cùng lúc
docker exec kafka kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --property "parse.key=true" \
  --property "key.separator=|" << 'EOF'
001|{"order_id":"001","event":"order_created","total":99.9,"ts":"10:30"}
001|{"order_id":"001","event":"payment_received","method":"card","ts":"10:32"}
002|{"order_id":"002","event":"order_created","total":149.9,"ts":"10:31"}
001|{"order_id":"001","event":"order_packed","warehouse":"HN","ts":"10:40"}
002|{"order_id":"002","event":"payment_received","method":"e-wallet","ts":"10:35"}
001|{"order_id":"001","event":"order_shipped","tracking":"VN-001","ts":"10:45"}
002|{"order_id":"002","event":"order_packed","warehouse":"HCM","ts":"10:50"}
EOF
```

### 4. Đọc events

```bash
# Đọc tất cả events từ đầu
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" → "

# Quan sát: order-001 và order-002 có thể xen kẽ nhau
# NHƯNG mỗi order: events theo đúng thứ tự (vì cùng key → cùng partition)
```

### 5. Replay — Rebuild trạng thái

```bash
# Consumer Group "order-state-builder" rebuild state từ đầu
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --group order-state-builder \
  --from-beginning \
  --property print.key=true

# Reset về đầu để rebuild lại (khi có bug)
docker exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group order-state-builder \
  --topic order-events \
  --reset-offsets \
  --to-earliest \
  --execute
```

### 6. Log Compaction

Để tối ưu storage, dùng log compaction — chỉ giữ event cuối cùng của mỗi key:

```bash
# Tạo topic compacted (dùng cho current-state snapshot)
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic order-state \
  --partitions 3 \
  --replication-factor 1 \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.01 \
  --config segment.ms=100
```

## Bài tập thêm

1. Viết consumer đọc `order-events` và maintain in-memory state (Python dict)
2. Simulate order-003 bị cancelled — thêm event `order_cancelled`
3. Đọc lại và verify state của order-003 phản ánh đúng cancellation
4. Thử reset offset và rebuild toàn bộ state từ đầu

## Code mẫu

Xem `examples/python/event_sourcing.py`
