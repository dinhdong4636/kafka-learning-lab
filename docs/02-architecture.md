# Kafka Architecture — Kiến Trúc Hệ Thống

## 1. Tổng quan kiến trúc

```
                        ┌─────────────────────────────────────┐
                        │           Kafka Cluster             │
                        │                                     │
  ┌──────────┐          │  ┌─────────┐  ┌─────────┐          │  ┌──────────────┐
  │ Producer │──write──►│  │Broker 1 │  │Broker 2 │          │  │Consumer      │
  │  App A   │          │  │         │  │         │          │  │Group A       │
  └──────────┘          │  │ P0(L)   │  │ P0(F)   │          │  │  Consumer 1  │
                        │  │ P1(F)   │  │ P1(L)   │          │  │  Consumer 2  │
  ┌──────────┐          │  │ P2(F)   │  │ P2(L)   │          │  └──────────────┘
  │ Producer │──write──►│  └─────────┘  └─────────┘          │
  │  App B   │          │                                     │  ┌──────────────┐
  └──────────┘          │  ┌─────────┐                        │  │Consumer      │
                        │  │Broker 3 │   ZooKeeper/KRaft      │  │Group B       │
                        │  │         │   (Metadata)           │  │  Consumer 3  │
                        │  │ P0(F)   │                        │  └──────────────┘
                        │  │ P1(F)   │                        │
                        │  │ P2(L)   │                        │
                        │  └─────────┘                        │
                        └─────────────────────────────────────┘

L = Leader, F = Follower (Replica)
```

---

## 2. Broker

Broker là **Kafka server process**. Mỗi broker:
- Lưu trữ một tập các partition trên disk
- Nhận write từ Producer (thông qua partition leader)
- Phục vụ read cho Consumer
- Replicate data sang các broker khác

### Broker ID

Mỗi broker có một ID duy nhất trong cluster:

```
broker.id=1   # Broker 1
broker.id=2   # Broker 2
broker.id=3   # Broker 3
```

### Controller Broker

Một broker được bầu làm **Controller** — quản lý:
- Leader election khi broker fail
- Partition assignment
- Topic creation/deletion

---

## 3. ZooKeeper vs KRaft

### ZooKeeper (legacy, trước Kafka 3.x)

ZooKeeper là hệ thống coordination bên ngoài, lưu metadata của Kafka:

```
ZooKeeper lưu:
  /brokers/ids/1         → broker 1 đang sống
  /brokers/ids/2         → broker 2 đang sống
  /topics/orders/partitions/0/state → leader là broker 2
  /controller            → broker 1 là controller
  /consumers/...         → consumer group offsets (cũ)
```

**Nhược điểm ZooKeeper:**
- Thêm thành phần vận hành
- ZooKeeper là bottleneck khi metadata lớn
- Phải scale riêng ZooKeeper

### KRaft (Kafka 3.3+ stable, Kafka 4.x default)

Kafka tự quản lý metadata bằng **Raft consensus protocol** — không cần ZooKeeper:

```
KRaft Mode:
  ┌────────────────────────────────────┐
  │  Kafka Cluster (KRaft)             │
  │                                    │
  │  ┌─────────┐  ┌─────────┐          │
  │  │Broker 1 │  │Broker 2 │          │
  │  │(Voter)  │  │(Voter)  │          │
  │  └─────────┘  └─────────┘          │
  │        │            │              │
  │        └────┬───────┘              │
  │        ┌────▼────┐                 │
  │        │Broker 3 │                 │
  │        │(Leader) │                 │
  │        └─────────┘                 │
  │  Internal topic: __cluster_metadata│
  └────────────────────────────────────┘
```

**Lợi ích KRaft:**
- Đơn giản hơn — 1 thành phần thay vì 2
- Scale tốt hơn — hàng triệu partitions
- Startup nhanh hơn

> **Note:** Trong lab này, chúng ta dùng KRaft (Kafka 3.7+). Các docker-compose đã cấu hình sẵn.

---

## 4. Data Flow — Luồng dữ liệu

### 4.1 Write Path (Producer → Broker)

```
1. Producer gửi message
      │
      ▼
2. Producer hỏi Metadata:
   "Topic 'orders', partition 0 đang ở broker nào?"
      │
      ▼
3. Kafka trả lời: "Broker 2 là leader của P0"
      │
      ▼
4. Producer gửi message trực tiếp đến Broker 2 (Leader P0)
      │
      ▼
5. Broker 2 write vào local log (P0)
      │
      ▼
6. Broker 2 replicate sang Broker 1 và Broker 3 (Followers P0)
      │
      ▼
7. Khi đủ ISR (In-Sync Replicas) ack, Broker 2 trả lời Producer: "OK"
```

### 4.2 Read Path (Broker → Consumer)

```
1. Consumer poll từ Kafka
      │
      ▼
2. Kafka kiểm tra: Consumer Group "payment-svc", topic "orders", P0
   → Consumer đang ở offset 42
      │
      ▼
3. Kafka gửi batch messages từ offset 42 trở đi
      │
      ▼
4. Consumer xử lý messages
      │
      ▼
5. Consumer commit offset 50 (đã xử lý đến đây)
```

---

## 5. Replication — Sao chép dữ liệu

### Replication Factor

```yaml
# Topic được tạo với replication factor = 3
replication.factor=3
# Nghĩa là: mỗi partition có 1 leader + 2 followers
```

### ISR (In-Sync Replicas)

ISR là tập các replica đang **theo kịp** leader:

```
Topic "orders", Partition 0:
  Leader:  Broker 1 (offset: 100)
  ISR:     [Broker 1, Broker 2, Broker 3]
  
  Broker 3 bị lag (network chậm):
  ISR:     [Broker 1, Broker 2]  ← Broker 3 bị loại khỏi ISR

  Broker 1 fail:
  Controller bầu leader mới từ ISR → Broker 2 thành Leader
```

### min.insync.replicas

```yaml
# Producer yêu cầu ít nhất 2 replica phải ack
min.insync.replicas=2

# Kết hợp với producer acks=all
# → write chỉ thành công khi ít nhất 2 broker xác nhận
# → mất an toàn khi chỉ còn 1 broker trong ISR
```

---

## 6. Log Storage — Lưu trữ trên disk

### Cấu trúc file

```
/kafka/data/
  └── orders-0/               # Topic "orders", Partition 0
      ├── 00000000000000000000.log    # Segment file (messages)
      ├── 00000000000000000000.index  # Offset index
      ├── 00000000000000000000.timeindex # Timestamp index
      ├── 00000000000001000000.log    # Segment mới (khi cũ đầy)
      └── leader-epoch-checkpoint
```

### Segment

Kafka không phải một file log khổng lồ, mà là nhiều **segment** nhỏ:

```
Partition Log:
  Segment 1: offset 0    → 999,999   (1GB)  [CLOSED]
  Segment 2: offset 1M   → 1,999,999 (1GB)  [CLOSED]
  Segment 3: offset 2M   → ...       (active) [OPEN, đang ghi]
  
Khi xóa theo retention:
  → Xóa toàn bộ segment cũ nhất (không xóa từng message)
```

### Zero-copy transfer

Kafka dùng `sendfile()` syscall để transfer data từ disk thẳng tới network socket — **không copy qua user space**. Đây là lý do Kafka có throughput cao dù đọc từ disk.

```
Thông thường:
  Disk → Kernel buffer → User space → Socket buffer → Network
  (4 copies, 2 context switches)

Kafka (zero-copy):
  Disk → Kernel buffer → Socket buffer → Network
  (2 copies, 0 context switches)
```

---

## 7. Network Protocol

Kafka dùng binary TCP protocol. Các ports mặc định:

```
9092  - Plaintext (PLAINTEXT)
9093  - TLS (SSL)  
9094  - SASL
2181  - ZooKeeper (legacy)
```

### Batching

Producer không gửi từng message một mà **batch**:

```yaml
# Producer config
batch.size=16384        # 16KB batch size
linger.ms=5             # Chờ tối đa 5ms để gom batch
compression.type=snappy # Nén batch trước khi gửi
```

Batching + compression = throughput cao, latency thấp.

---

## 8. Kafka Streams & ksqlDB (nâng cao)

Kafka Streams là **thư viện xử lý stream** chạy trong application process:

```
Input Topic → [Filter] → [Transform] → [Aggregate] → Output Topic
              (stateless) (stateless)    (stateful)
```

ksqlDB là SQL interface cho Kafka Streams:

```sql
-- Đếm số orders theo product trong 5 phút gần nhất
CREATE TABLE order_counts AS
  SELECT product_id, COUNT(*) AS cnt
  FROM orders_stream
  WINDOW TUMBLING (SIZE 5 MINUTES)
  GROUP BY product_id;
```

---

## Tóm tắt kiến trúc

| Thành phần | Vai trò |
|-----------|---------|
| Broker | Lưu trữ & phục vụ data |
| Controller | Quản lý cluster metadata, leader election |
| ZooKeeper/KRaft | Coordination & metadata storage |
| Topic | Danh mục event |
| Partition | Đơn vị song song hóa & replication |
| Leader | Partition replica nhận write/read |
| Follower | Replica sao chép từ leader |
| ISR | Tập replicas đang theo kịp leader |
| Producer | Gửi events |
| Consumer Group | Nhóm xử lý events song song |

**Bước tiếp theo:** `docs/03-partitioning.md` — Phân vùng dữ liệu và replication chi tiết.
