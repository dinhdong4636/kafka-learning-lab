# Scenario 3: Microservices Decoupling — Tách ghép dịch vụ

## Bài toán: Saga Pattern

Khi một user đặt hàng, cần thực hiện chuỗi hành động:
1. Tạo order
2. Trừ tồn kho
3. Charge tiền
4. Gửi email xác nhận

Nếu bước 3 thất bại → phải rollback bước 1 và 2!

```
CÁCH CŨ — Distributed Transaction (2PC):
  Order Service → BEGIN TRANSACTION
    → Reserve inventory (lock DB)
    → Charge payment (lock DB)
    → Send email
  → COMMIT / ROLLBACK
  
  Vấn đề:
  - Lock tables → throughput thấp
  - Các services phải "biết nhau"
  - Payment service phải expose API cho Order service
  - Nếu 1 service down → toàn bộ transaction treo

CÁCH MỚI — Saga Pattern với Kafka:
  Mỗi service publish event khi thành công/thất bại
  Các service phản ứng với events của nhau
  Không cần lock, không cần biết nhau
```

## Saga Choreography

```
                        ┌─────────────────────────────────────────────┐
User                    │                  Kafka                       │
  │                     │                                              │
  │ Place Order         │  order-events   inventory-events  pay-events │
  ▼                     │                                              │
[Order Svc]─────────────►order_created──────────────────────────────► │
                        │              [Inventory Svc] reads           │
                        │              Reserve stock                   │
                        │              ◄──inventory_reserved──────────►│
                        │                              [Payment Svc]   │
                        │                              reads, charges  │
                        │                              ◄──payment_ok──►│
                        │ [Order Svc] reads ◄──────────────────────── │
                        │ Update order status = "confirmed"            │
                        │ ──────────► order_confirmed ───────────────► │
                        │                              [Email Svc]     │
                        │                              sends email     │
```

## Thực hành

### Setup topics

```bash
cd docker/multi-broker
docker compose up -d

# Tạo các topics
for topic in order-events inventory-events payment-events notification-events; do
  docker exec kafka-1 kafka-topics.sh \
    --bootstrap-server kafka-1:9092 \
    --create \
    --topic $topic \
    --partitions 3 \
    --replication-factor 3
done

docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --list
```

### Simulate Order Flow

```bash
# Step 1: User đặt hàng → Order Service publish event
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-001|{"order_id":"ord-001","event":"order_created","user_id":"u-123","items":[{"sku":"A1","qty":2}],"total":199000,"timestamp":"2024-01-15T10:00:00Z"}
EOF

# Step 2: Inventory Service nhận và xử lý
# Terminal khác — giả lập Inventory Service
docker exec kafka-1 kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic order-events \
  --group inventory-svc \
  --from-beginning \
  --property print.key=true

# Inventory Service sẽ publish kết quả
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic inventory-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-001|{"order_id":"ord-001","event":"inventory_reserved","items":[{"sku":"A1","qty":2,"warehouse":"HN"}],"timestamp":"2024-01-15T10:00:05Z"}
EOF

# Step 3: Payment Service nhận và xử lý
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic payment-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-001|{"order_id":"ord-001","event":"payment_success","amount":199000,"transaction_id":"txn-456","timestamp":"2024-01-15T10:00:08Z"}
EOF

# Step 4: Order Service cập nhật trạng thái
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-001|{"order_id":"ord-001","event":"order_confirmed","timestamp":"2024-01-15T10:00:10Z"}
EOF
```

### Simulate Compensating Transaction (Rollback)

```bash
# Scenario: Payment thất bại → cần hoàn lại inventory

# Step 1: Payment fail
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic payment-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-002|{"order_id":"ord-002","event":"payment_failed","reason":"insufficient_funds","timestamp":"2024-01-15T10:01:00Z"}
EOF

# Step 2: Inventory Service nhận payment_failed → release stock
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic inventory-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-002|{"order_id":"ord-002","event":"inventory_released","reason":"payment_failed","timestamp":"2024-01-15T10:01:02Z"}
EOF

# Step 3: Order Service cập nhật
docker exec kafka-1 kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
ord-002|{"order_id":"ord-002","event":"order_cancelled","reason":"payment_failed","timestamp":"2024-01-15T10:01:03Z"}
EOF
```

### Đọc toàn bộ timeline của một order

```bash
# Xem tất cả events của ord-001 từ tất cả topics
for topic in order-events inventory-events payment-events notification-events; do
  echo "=== $topic ==="
  docker exec kafka-1 kafka-console-consumer.sh \
    --bootstrap-server kafka-1:9092 \
    --topic $topic \
    --from-beginning \
    --timeout-ms 2000 \
    --property print.key=true \
    2>/dev/null | grep "ord-001"
done
```

---

## Anti-pattern: Avoid Temporal Coupling

```
Sai (Temporal Coupling):
  Order Service → HTTP POST → Payment Service
  Nếu Payment Service down → Order Service bị block!

Đúng (Async via Kafka):
  Order Service → publish "order_created" → Kafka
  Order Service trả lời user ngay: "Đơn hàng đang xử lý"
  Payment Service xử lý sau → publish "payment_completed"
  Order Service update status → notify user
```

---

## Pattern: Outbox Pattern (chống mất message)

Vấn đề: Service ghi DB và publish Kafka trong cùng một lúc, nhưng 2 hành động này không atomic:

```
1. UPDATE orders SET status='confirmed' → DB commit OK
2. kafka.publish("order_confirmed") → FAIL (network đứt)
→ State inconsistency: DB says confirmed, nhưng notification không được gửi
```

**Giải pháp — Outbox Pattern:**

```sql
-- Cùng một DB transaction
BEGIN;
  UPDATE orders SET status = 'confirmed' WHERE id = 'ord-001';
  INSERT INTO outbox (topic, key, payload, created_at)
    VALUES ('order-events', 'ord-001', '{"event":"order_confirmed",...}', NOW());
COMMIT;
-- Nếu transaction fail → cả 2 không được ghi
```

```
Outbox table → [CDC / Polling] → Kafka
  Debezium (Change Data Capture) đọc binlog → publish vào Kafka
  → Đảm bảo: ghi DB ↔ publish Kafka là atomic
```

---

## Bài tập

1. Implement "order timeout" saga: nếu payment_success không đến trong 5 phút → cancel order
2. Thêm `notification-service` consumer: đọc `order_confirmed` → "gửi" email (print ra)
3. Thêm `analytics-service` consumer: đếm số orders confirmed/cancelled per phút
4. Simulate payment service bị down — verify order service không bị ảnh hưởng

## Code mẫu

Xem `examples/python/saga_pattern.py`
