# Delivery Guarantees — Đảm Bảo Tin Nhắn

## 1. Ba mức độ đảm bảo

```
At-most-once:   Gửi nhiều nhất 1 lần. Có thể mất message. Không bao giờ duplicate.
At-least-once:  Gửi ít nhất 1 lần. Có thể duplicate. Không bao giờ mất.
Exactly-once:   Gửi đúng 1 lần. Không mất, không duplicate.
```

---

## 2. At-most-once (Có thể mất message)

### Producer side

```python
# acks=0 — không chờ broker xác nhận
producer = KafkaProducer(
    acks=0,          # Fire and forget
    retries=0        # Không retry
)
producer.send("orders", value=order_data)
# Nếu broker chết ngay sau khi receive → message mất
```

### Consumer side

```python
# Commit trước khi xử lý
for message in consumer:
    consumer.commit()    # Commit offset TRƯỚC
    process(message)     # Nếu crash ở đây → message không được xử lý
                         # Nhưng offset đã commit → không đọc lại
```

**Dùng khi:** Metrics, monitoring, log aggregation — mất vài % data vẫn chấp nhận được.

---

## 3. At-least-once (Có thể duplicate)

### Producer side

```python
# acks=all — chờ tất cả ISR xác nhận
producer = KafkaProducer(
    acks='all',       # Chờ tất cả ISR
    retries=3,        # Retry khi lỗi
    retry_backoff_ms=100
)
# Vấn đề: Producer gửi, broker nhận, broker ack nhưng mạng đứt
# → Producer không nhận được ack → retry → DUPLICATE
```

### Consumer side

```python
# Commit sau khi xử lý
for message in consumer:
    process(message)     # Xử lý
    consumer.commit()    # Commit sau
    # Nếu crash trước commit → đọc lại → DUPLICATE xử lý
```

**Dùng khi:** Hầu hết các use case có thể idempotent (xử lý duplicate an toàn).

### Idempotent Consumer Pattern

```python
def process(message):
    order_id = message.value['order_id']
    
    # Kiểm tra đã xử lý chưa (dùng Redis/DB)
    if redis.get(f"processed:{order_id}"):
        return  # Skip duplicate
    
    # Xử lý
    charge_payment(message.value)
    
    # Đánh dấu đã xử lý
    redis.set(f"processed:{order_id}", 1, ex=86400)
    
    consumer.commit()
```

---

## 4. Exactly-once (EOS — Exactly Once Semantics)

### Idempotent Producer

```python
# Kafka 0.11+ hỗ trợ Idempotent Producer
producer = KafkaProducer(
    enable_idempotence=True  # Bật idempotence
    # Tự động set: acks=all, retries=MAX_INT, max.in.flight.requests.per.connection=5
)
# Kafka gán sequence number cho mỗi message
# Nếu duplicate → Kafka tự dedup ở broker
```

Idempotent Producer chỉ xử lý duplicate trong **một session** của producer. Nếu producer restart → sequence number reset.

### Transactional Producer

```python
# Exactly-once end-to-end: consume → transform → produce
producer = KafkaProducer(
    transactional_id='order-processor-1',  # Stable ID
    enable_idempotence=True
)
producer.init_transactions()

consumer = KafkaConsumer(
    'raw-orders',
    isolation_level='read_committed'  # Chỉ đọc committed transactions
)

for message in consumer:
    try:
        producer.begin_transaction()
        
        # Transform và gửi sang topic khác
        processed = transform(message.value)
        producer.send('processed-orders', value=processed)
        
        # Commit consumer offset như một phần của transaction
        producer.send_offsets_to_transaction(
            {TopicPartition('raw-orders', message.partition): 
             OffsetAndMetadata(message.offset + 1, '')},
            'my-consumer-group'
        )
        
        producer.commit_transaction()
        
    except Exception as e:
        producer.abort_transaction()
        raise
```

### Cơ chế hoạt động EOS

```
Transactional Coordinator (trên broker):

1. Producer BEGIN_TRANSACTION
   → Coordinator tạo transaction record với PID (Producer ID)

2. Producer SEND messages
   → Messages được ghi với "transactional" flag
   → Consumer với isolation_level=read_committed KHÔNG thấy

3. Producer COMMIT_TRANSACTION
   → Coordinator ghi COMMIT marker
   → Consumer với read_committed bây giờ thấy messages

4. Producer ABORT_TRANSACTION
   → Coordinator ghi ABORT marker
   → Messages bị bỏ qua vĩnh viễn
```

### Zombie Producer Problem

```
Producer 1 (cũ) đang trong transaction
  → Network timeout
  → Producer 2 (mới) được tạo với cùng transactional_id
  → Producer 2 "fences" Producer 1
  → Producer 1 bị từ chối nếu cố commit
  → Đảm bảo chỉ có 1 producer active tại một thời điểm
```

---

## 5. So sánh và Chọn lựa

```
                At-most-once    At-least-once    Exactly-once
Mất message:    Có              Không            Không
Duplicate:      Không           Có               Không
Throughput:     Cao nhất        Cao              Thấp hơn (~20%)
Latency:        Thấp nhất       Thấp             Cao hơn
Complexity:     Thấp            Trung bình       Cao
```

### Decision tree

```
Mất message có chấp nhận được không?
  ├── Có → At-most-once (metrics, analytics aggregation)
  └── Không
        ├── Xử lý có thể idempotent không?
        │     ├── Có → At-least-once + Idempotent Consumer
        │     │        (đơn giản, hiệu năng tốt)
        │     └── Không (chuyển tiền, booking...)
        │             → Exactly-once (EOS)
```

---

## 6. Bài toán thực tế: Chuyển tiền ngân hàng

### Vấn đề

```
Topic: "transfer-requests"
  Message: { from: "acc-A", to: "acc-B", amount: 1000000 }

At-least-once + không idempotent:
  → Duplicate message → Chuyển tiền 2 lần → BIG PROBLEM
```

### Giải pháp 1: Idempotency Key

```python
def process_transfer(message):
    transfer_id = message.value['transfer_id']
    
    # Dùng database unique constraint
    try:
        db.execute("""
            INSERT INTO processed_transfers (transfer_id, processed_at)
            VALUES (%s, NOW())
        """, (transfer_id,))
        
        # Chỉ execute nếu INSERT thành công (không duplicate)
        execute_bank_transfer(
            message.value['from'],
            message.value['to'],
            message.value['amount']
        )
        
    except UniqueViolationError:
        # Duplicate message, skip
        logger.info(f"Duplicate transfer {transfer_id}, skipping")
    
    consumer.commit()
```

### Giải pháp 2: Exactly-once với Transactions

```python
def process_with_eos(message):
    producer.begin_transaction()
    try:
        transfer = message.value
        
        # Cập nhật balance (trong DB transaction)
        with db.transaction():
            db.execute("UPDATE accounts SET balance = balance - %s WHERE id = %s",
                      (transfer['amount'], transfer['from']))
            db.execute("UPDATE accounts SET balance = balance + %s WHERE id = %s",
                      (transfer['amount'], transfer['to']))
        
        # Gửi notification event
        producer.send('transfer-completed', value={
            'transfer_id': transfer['transfer_id'],
            'status': 'success'
        })
        
        # Commit Kafka offset cùng với transaction
        producer.send_offsets_to_transaction(
            {TopicPartition('transfer-requests', message.partition):
             OffsetAndMetadata(message.offset + 1, '')},
            'transfer-processor'
        )
        
        producer.commit_transaction()
        
    except Exception as e:
        producer.abort_transaction()
        # Offset không được commit → message sẽ được đọc lại
        raise
```

---

## 7. Producer Acknowledgment Modes

```yaml
acks=0:
  Producer không chờ ack
  Throughput: Tối đa
  Risk: Mất message nếu broker crash trước khi ghi

acks=1:
  Chờ leader ack sau khi ghi vào local log
  Throughput: Cao
  Risk: Mất message nếu leader crash trước khi replicate

acks=all (acks=-1):
  Chờ tất cả ISR ack
  Throughput: Thấp hơn (~30%)
  Risk: Không mất message miễn là ít nhất min.insync.replicas còn sống
```

### Ví dụ minh họa

```
Cluster: 3 brokers, RF=3, min.insync.replicas=2

Producer gửi với acks=all:
  → Broker 1 (leader) nhận, ghi local
  → Broker 2 replicate, ack leader
  → min.insync.replicas=2 đã đủ
  → Leader ack producer
  → Broker 3 chậm? Không sao, message đã an toàn

Broker 2 và 3 đều down (chỉ còn Broker 1):
  → ISR = [Broker 1] = 1 < min.insync.replicas=2
  → Producer nhận NotEnoughReplicasException
  → Message không được ghi → Producer retry
  → Tốt hơn là ghi và mất!
```

---

## Tóm tắt

| Scenario | Strategy | Key Config |
|---------|----------|-----------|
| Metrics/Logs | At-most-once | acks=0, enable_auto_commit=True |
| Notifications | At-least-once | acks=1, commit sau xử lý |
| Orders/Inventory | At-least-once + Idempotency Key | acks=all, dedup ở DB |
| Financial transactions | Exactly-once | transactional_id, isolation_level=read_committed |

**Bước tiếp theo:** `docs/06-performance.md` — Tuning, benchmarking, và giám sát Kafka.
