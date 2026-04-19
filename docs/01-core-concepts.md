# Kafka Core Concepts — Khái Niệm Cốt Lõi

## 1. Kafka là gì?

Kafka là một **distributed event streaming platform** — nền tảng truyền phát sự kiện phân tán. Nó được LinkedIn xây dựng năm 2011, sau đó open-source qua Apache.

### Kafka KHÔNG phải là:
- Queue truyền thống (RabbitMQ, ActiveMQ) — dù có thể dùng như vậy
- Database — dù có thể lưu trữ dài hạn
- Message broker thuần túy

### Kafka LÀ:
- **Distributed log** — nhật ký phân tán, append-only, có thể replay
- **Event bus** — trục truyền thông giữa các hệ thống
- **Stream processor** — xử lý luồng dữ liệu real-time (với Kafka Streams)

---

## 2. Vấn đề Kafka giải quyết

### Bài toán: Hệ thống monolith → microservices

```
TRƯỚC (point-to-point, N×M connections):

  ServiceA ──────────► ServiceB
      │                    │
      └──────► ServiceC ◄──┘
                   │
                   └──► ServiceD
```

Với 10 services, bạn có thể cần đến 45 kết nối trực tiếp. Mỗi service phải biết địa chỉ của service khác. Khi một service chết, chuỗi gọi bị gián đoạn.

```
SAU (qua Kafka, N+M connections):

  ServiceA ──┐
  ServiceB ──┤──► Kafka ──┬──► ServiceC
  ServiceD ──┘            ├──► ServiceE
                          └──► ServiceF
```

Producer không biết Consumer tồn tại. Consumer không biết Producer là ai. Kafka là **trung tâm trao đổi sự kiện**.

---

## 3. Các khái niệm cốt lõi

### 3.1 Event (Sự kiện)

Một **event** là một bản ghi về điều đã xảy ra:

```
Event:
  Key:     "user-123"
  Value:   { "action": "purchase", "item": "SKU-456", "amount": 99.9 }
  Headers: { "source": "mobile-app", "version": "2.1" }
  Timestamp: 2024-01-15T10:30:00Z
```

Event là **immutable** — không thể sửa, chỉ có thể thêm mới.

### 3.2 Topic

**Topic** là danh mục / kênh để phân loại event. Giống như một bảng trong database nhưng chỉ append.

```
Topic: "orders"
  ├── Event: order-created
  ├── Event: order-paid
  └── Event: order-shipped

Topic: "user-events"
  ├── Event: user-registered
  └── Event: user-logged-in
```

### 3.3 Partition

Mỗi topic được chia thành nhiều **partition** — đây là đơn vị song song hóa của Kafka.

```
Topic "orders" với 3 partitions:

Partition 0: [msg0] [msg3] [msg6] [msg9] ...
Partition 1: [msg1] [msg4] [msg7] ...
Partition 2: [msg2] [msg5] [msg8] ...
```

- Thứ tự chỉ đảm bảo **trong cùng một partition**
- Nhiều partition = nhiều throughput song song
- Mỗi partition là một file log trên disk

### 3.4 Offset

**Offset** là vị trí của một message trong partition — số nguyên tăng dần, bắt đầu từ 0.

```
Partition 0:
  Offset 0: { order_id: "A1", status: "created" }
  Offset 1: { order_id: "A2", status: "created" }
  Offset 2: { order_id: "A1", status: "paid" }
  Offset 3: { order_id: "A3", status: "created" }
                                              ^
                                     Consumer đang đọc tới đây
```

Consumer tự quản lý offset — có thể đọc lại từ đầu bất cứ lúc nào.

### 3.5 Broker

**Broker** là một Kafka server. Một cluster thường có 3-5 brokers.

```
Kafka Cluster (3 brokers):

  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
  │  Broker 1    │  │  Broker 2    │  │  Broker 3    │
  │  (Leader P0) │  │  (Leader P1) │  │  (Leader P2) │
  │  (Replica P1)│  │  (Replica P2)│  │  (Replica P0)│
  └──────────────┘  └──────────────┘  └──────────────┘
```

### 3.6 Producer

**Producer** gửi event vào Kafka topic. Producer quyết định event nào vào partition nào (thông qua key hoặc custom partitioner).

```
Producer logic:
  - Không có key → round-robin giữa các partitions
  - Có key       → hash(key) % num_partitions
                   → cùng key luôn vào cùng partition
```

### 3.7 Consumer & Consumer Group

**Consumer** đọc event từ topic. **Consumer Group** là nhóm consumers cùng xử lý một topic.

```
Topic "orders" (3 partitions) + Consumer Group "payment-service" (2 consumers):

  P0 ──► Consumer A
  P1 ──► Consumer A  (A xử lý 2 partitions)
  P2 ──► Consumer B

Nếu thêm Consumer C:
  P0 ──► Consumer A
  P1 ──► Consumer B
  P2 ──► Consumer C  (mỗi consumer 1 partition)

Nếu có 4 consumers thì 1 consumer bị idle — không có partition để xử lý
```

---

## 4. So sánh Kafka vs các hệ thống khác

| Tính năng | Kafka | RabbitMQ | Redis Pub/Sub | SQS |
|-----------|-------|----------|---------------|-----|
| Lưu trữ message sau khi consumed | Có (retention) | Không | Không | Không |
| Replay message | Có | Không | Không | Không |
| Throughput | Rất cao (triệu msg/s) | Cao | Rất cao | Cao |
| Ordering | Per-partition | Per-queue | Không | Không |
| Consumer groups | Có | Không (Exchange) | Không | Có |
| Distributed | Có (native) | Plugin | Không | Managed |
| Use case chính | Event streaming | Task queue | Real-time notify | Cloud queue |

---

## 5. Khi nào KHÔNG dùng Kafka

- Cần **request-response** (HTTP/gRPC phù hợp hơn)
- Message size **rất lớn** (>1MB thường xuyên) — dùng S3 + Kafka để gửi reference
- Team nhỏ, **hạ tầng đơn giản** — RabbitMQ hay SQS dễ vận hành hơn
- Cần **transaction phức tạp** spanning nhiều systems — saga pattern vẫn cần thêm orchestrator

---

## 6. Retention Policy

Kafka **không xóa message ngay sau khi consumed**. Có thể cấu hình:

```yaml
# Xóa sau 7 ngày (mặc định)
log.retention.hours=168

# Xóa khi vượt 10GB
log.retention.bytes=10737418240

# Compaction — chỉ giữ giá trị mới nhất của mỗi key
log.cleanup.policy=compact
```

**Log compaction** rất hữu ích cho use case "current state" — chỉ cần trạng thái cuối cùng của mỗi entity.

---

## Tóm tắt

```
Producer  ──[write]──►  Topic (N Partitions)  ──[read]──►  Consumer Group
                              │
                        Lưu trữ trên disk
                        Offset-based tracking
                        Replicated across brokers
                        Retention: time/size based
```

**Bước tiếp theo:** `docs/02-architecture.md` — Kiến trúc broker, ZooKeeper vs KRaft, và cách data flow qua cluster.
