# Partitioning & Replication — Phân Vùng và Sao Chép

## 1. Tại sao cần Partition?

Partition là **bí quyết scalability** của Kafka.

### Không có partition (1 log duy nhất)

```
Topic "orders":
  [msg1][msg2][msg3][msg4]...

  Chỉ 1 consumer có thể đọc tại một thời điểm
  Chỉ 1 broker có thể lưu (không scale out)
  Throughput bị giới hạn bởi 1 disk, 1 CPU
```

### Với 3 partitions

```
Topic "orders" (3 partitions trên 3 brokers):

  Broker 1 — Partition 0: [A][D][G]...   ← Consumer 1 đọc
  Broker 2 — Partition 1: [B][E][H]...   ← Consumer 2 đọc
  Broker 3 — Partition 2: [C][F][I]...   ← Consumer 3 đọc

  Throughput = 3× (3 disks, 3 CPUs, 3 consumers song song)
```

---

## 2. Partition Assignment Strategy

### Round-robin (không có key)

```python
# Producer không set key
producer.send("orders", value=json.dumps(order))

# Kafka phân phối round-robin:
# Message 1 → Partition 0
# Message 2 → Partition 1
# Message 3 → Partition 2
# Message 4 → Partition 0 (bắt đầu lại)
```

**Hệ quả:** Không đảm bảo ordering giữa các messages liên quan.

### Key-based (có key)

```python
# Producer set key = customer_id
producer.send("orders", key="customer-123", value=json.dumps(order))

# Kafka tính: hash("customer-123") % 3 = 1
# → Tất cả orders của customer-123 vào Partition 1
# → Đảm bảo ordering cho cùng một customer
```

**Key design — bài toán thực tế:**

| Use case | Key nên là | Lý do |
|----------|-----------|-------|
| E-commerce order | customer_id | Ordering per customer |
| Payment | account_id | Idempotency |
| IoT sensor | device_id | Time-series per device |
| User event | user_id | Per-user event sequence |
| Log aggregation | service_name | Group by service |

### Partition skew — Vấn đề Hot Partition

```
Key: user_id, nhưng user VIP chiếm 80% traffic

Partition 0: [user-VIP-1 messages × 10000]  ← HOT
Partition 1: [user-A, user-B, user-C ...]
Partition 2: [user-D, user-E ...]

→ Consumer 0 bị quá tải, Consumer 1 và 2 idle
```

**Giải pháp:**
```python
# Thêm salt vào key để phân tán
import random
suffix = random.randint(0, 2)  # 3 sub-partitions
key = f"user-VIP-1-{suffix}"

# Hoặc dùng custom partitioner
class StickyPartitioner:
    def partition(self, key, all_partitions, available_partitions):
        # Logic phân phối tùy chỉnh
        ...
```

---

## 3. Replication Factor

### Công thức chọn Replication Factor

```
Replication Factor = RF
Min Brokers để cluster hoạt động = RF - floor(RF/2)

RF=1: cần 1/1 broker (không chịu lỗi)
RF=2: cần 2/2 broker (chịu lỗi 0 broker — nguy hiểm)
RF=3: cần 2/3 broker (chịu lỗi 1 broker) ← KHUYẾN NGHỊ
RF=5: cần 3/5 broker (chịu lỗi 2 brokers)
```

### Ví dụ cluster 3 brokers, RF=3

```
Topic "orders" (3 partitions, RF=3):

         Broker 1    Broker 2    Broker 3
P0:      Leader      Follower    Follower
P1:      Follower    Leader      Follower
P2:      Follower    Follower    Leader

Broker 2 fail:
         Broker 1    Broker 2    Broker 3
P0:      Leader      [dead]      Follower
P1:      Leader      [dead]      Follower  ← P1 elected new leader
P2:      Follower    [dead]      Leader

Cluster vẫn hoạt động bình thường!
```

---

## 4. Leader Election

### Quá trình bầu leader

```
Bình thường:
  P0 leader = Broker 1, ISR = [1, 2, 3]

Broker 1 fail:
  Controller nhận heartbeat timeout từ Broker 1
  Controller chọn leader mới từ ISR: Broker 2
  Controller cập nhật metadata: P0 leader = Broker 2
  Producer được thông báo, chuyển kết nối sang Broker 2

Broker 1 phục hồi:
  Broker 1 kết nối lại, nhận biết mình đang lag
  Bắt đầu replicate từ Broker 2 (current leader)
  Sau khi theo kịp, được thêm lại vào ISR
  (Không tự động trở thành leader trừ khi dùng auto.leader.rebalance)
```

### Preferred Leader

```yaml
# Kafka gán preferred leader khi tạo topic
# Ví dụ: P0 preferred leader = Broker 1

# Sau khi failover và recovery, trigger rebalance:
kafka-leader-election.sh \
  --bootstrap-server localhost:9092 \
  --election-type PREFERRED \
  --all-topic-partitions
```

---

## 5. Partition Count — Bao nhiêu partition là đủ?

### Công thức ước lượng

```
Target throughput = T (messages/second)
Throughput per partition = P (dựa trên benchmark)
  - Write: ~10MB/s per partition (thông thường)
  - Read: ~50MB/s per partition

Number of partitions = ceil(T / P)
```

### Thực tế

```
Production guideline:
  - Bắt đầu với: max(target_throughput/50MB, target_throughput/10MB, num_consumers)
  - LinkedIn: 1 partition per 10MB/s throughput target
  - Uber: partition = 2 × num_consumers

Ví dụ:
  - 100 consumer instances
  - Target: 500MB/s write throughput
  - Partitions = max(100, 500/10) = 100
```

### Chi phí của nhiều partition

```
Mỗi partition có chi phí:
  - 1 file descriptor mở
  - ~1MB RAM cho index
  - Replication overhead

Kafka đề xuất: không quá 4000 partitions per broker
                tổng cluster không quá 200,000 partitions
```

---

## 6. Bài toán thực hành: Thiết kế partition cho hệ thống e-commerce

### Yêu cầu

```
- 100,000 orders/phút (peak)
- 1,000 consumers instances
- Cần ordering per customer
- Chịu lỗi 1 broker
```

### Phân tích

```
1. Topic: "orders"
   - 100,000 orders/phút = ~1,667 msg/s
   - Avg order size: ~1KB → 1.6MB/s
   - Target partitions = max(1000 consumers, 1.6MB/10MB) = 1000
   - Thực tế: 100 partitions đủ (1 consumer xử lý 10 partitions)
   
2. Replication Factor: 3 (chịu lỗi 1 broker)

3. Key: customer_id
   - Đảm bảo ordering per customer
   - Nếu có hot customer: thêm suffix

4. Retention: 7 ngày
   - 1.6MB/s × 86400s × 7 days × 3 replicas ≈ 2.9TB
   - Plan disk accordingly
```

---

## 7. Thực hành với Docker

```bash
# Vào môi trường multi-broker
cd docker/multi-broker && docker compose up -d

# Tạo topic với 3 partitions, RF=3
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 3

# Xem phân bổ partition
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic orders

# Output mẫu:
# Topic: orders  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
# Topic: orders  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
# Topic: orders  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2

# Simulate broker failure — dừng broker 1
docker stop kafka-1

# Xem leader election
docker exec kafka-2 kafka-topics.sh \
  --bootstrap-server kafka-2:9092 \
  --describe \
  --topic orders

# P0 leader đã chuyển sang broker 2 hoặc 3!
```

**Bước tiếp theo:** `docs/04-consumer-groups.md` — Consumer Groups, offset management, và rebalancing.
