# Consumer Groups & Offset Management

## 1. Consumer Group là gì?

Consumer Group là tập hợp các consumer **cùng đọc một topic** nhưng **mỗi partition chỉ được xử lý bởi 1 consumer trong group tại một thời điểm**.

```
Không dùng Consumer Group (mỗi consumer độc lập):
  
  Consumer A ──►  P0, P1, P2  (đọc toàn bộ)
  Consumer B ──►  P0, P1, P2  (đọc toàn bộ, trùng lặp)
  
  → Dùng cho: Fan-out pattern (broadcast)
  → Ví dụ: 2 services khác nhau cùng nghe "orders" topic

Dùng Consumer Group (group-id = "payment-svc"):

  Consumer 1 ──►  P0
  Consumer 2 ──►  P1
  Consumer 3 ──►  P2
  
  → Dùng cho: Load balancing, scale out processing
  → Ví dụ: 3 instances của payment-service cùng xử lý
```

### Ví dụ thực tế: Fan-out

```
Topic: "orders"

Consumer Group "payment-svc":
  → Charge tiền

Consumer Group "inventory-svc":
  → Trừ tồn kho

Consumer Group "notification-svc":
  → Gửi email xác nhận

Tất cả 3 groups đều nhận đủ 100% messages!
```

---

## 2. Offset Management

### Offset là gì?

```
Partition 0:
  Offset: 0    1    2    3    4    5    6    7    8    9
  Msg:   [A]  [B]  [C]  [D]  [E]  [F]  [G]  [H]  [I]  [J]
                                    ^
                          Consumer đang ở đây (offset 5)
                          Committed offset = 5
                          Next fetch = offset 5
```

### Commit Offset

Consumer **commit offset** để Kafka biết đã xử lý đến đâu:

```python
# Auto commit (mặc định, nguy hiểm)
consumer = KafkaConsumer(
    'orders',
    enable_auto_commit=True,
    auto_commit_interval_ms=5000  # commit mỗi 5 giây
)
# Vấn đề: commit trước khi xử lý xong → có thể mất message

# Manual commit (khuyến nghị)
consumer = KafkaConsumer(
    'orders',
    enable_auto_commit=False
)

for message in consumer:
    process(message)          # Xử lý xong
    consumer.commit()         # Mới commit
    # Nếu crash trước commit: message được xử lý lại (at-least-once)
```

### Committed Offset lưu ở đâu?

```
Internal topic: __consumer_offsets

Key:   (group_id, topic, partition)
Value: offset

Ví dụ:
  ("payment-svc", "orders", 0) → offset 1234
  ("payment-svc", "orders", 1) → offset 987
  ("payment-svc", "orders", 2) → offset 1456
```

### Reset Offset

```bash
# Đọc lại từ đầu (earliest)
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-svc \
  --topic orders \
  --reset-offsets \
  --to-earliest \
  --execute

# Đọc từ thời điểm cụ thể
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-svc \
  --topic orders \
  --reset-offsets \
  --to-datetime "2024-01-15T10:00:00.000" \
  --execute

# Đọc N message từ cuối
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-svc \
  --topic orders \
  --reset-offsets \
  --shift-by -100 \  # Lùi lại 100 messages
  --execute
```

---

## 3. Rebalancing — Phân phối lại Partition

### Khi nào Rebalance xảy ra?

```
1. Consumer mới join group
2. Consumer bị timeout (crash hoặc chậm)
3. Topic thêm partition mới
4. Consumer chủ động rời group
```

### Stop-the-world Rebalance (Eager Rebalance)

Chiến lược mặc định (EagerAssignor):

```
Trạng thái ban đầu:
  Consumer 1: P0, P1
  Consumer 2: P2, P3

Consumer 3 join:
  PHASE 1 — Revoke tất cả:
    Consumer 1: (none) ← dừng xử lý
    Consumer 2: (none) ← dừng xử lý

  PHASE 2 — Reassign:
    Consumer 1: P0, P3
    Consumer 2: P1
    Consumer 3: P2

  → Trong suốt quá trình, không có message nào được xử lý!
  → Với partition nhiều và message backlog lớn, đây là vấn đề lớn
```

### Cooperative/Incremental Rebalance

Kafka 2.4+ với CooperativeStickyAssignor:

```
Consumer 3 join:
  PHASE 1 — Chỉ revoke partitions cần di chuyển:
    Consumer 1: P0, P1 → P0 (chỉ revoke P1)
    Consumer 2: P2, P3 → P2 (chỉ revoke P3)
    Consumer 3: (waiting)

  PHASE 2 — Assign cho Consumer 3:
    Consumer 3: P1, P3

  → Consumer 1 và 2 vẫn xử lý P0, P2 trong suốt quá trình!
```

```python
# Cấu hình Cooperative Rebalance
consumer = KafkaConsumer(
    'orders',
    group_id='payment-svc',
    partition_assignment_strategy=[CooperativeStickyAssignor]
)
```

### Session Timeout vs Heartbeat

```
Consumer gửi heartbeat tới Coordinator broker mỗi X ms

                Consumer                  Broker (Coordinator)
                    │                              │
                    │──── heartbeat ──────────────►│
                    │◄─── OK ─────────────────────│
                    │                              │
                    │    (timeout...)              │
                    │                              │
                    │                              │ ← No heartbeat received
                    │                              │ ← Trigger rebalance
```

```yaml
# Tuning thông số
session.timeout.ms=45000      # Timeout để coi consumer đã chết (mặc định 45s)
heartbeat.interval.ms=3000    # Tần suất gửi heartbeat (nên = session.timeout/3)
max.poll.interval.ms=300000   # Thời gian tối đa giữa 2 lần poll
                              # Nếu xử lý chậm hơn giá trị này → bị kick
```

---

## 4. Consumer Lag

**Consumer Lag** = khoảng cách giữa offset hiện tại của consumer và offset mới nhất của partition.

```
Partition 0:
  Latest offset (Producer đã ghi): 10,000
  Consumer committed offset:        9,500
  
  Lag = 10,000 - 9,500 = 500 messages
```

### Xem Consumer Lag

```bash
# CLI
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-svc \
  --describe

# Output:
# GROUP         TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# payment-svc   orders  0          9500            10000           500
# payment-svc   orders  1          8000            8000            0
# payment-svc   orders  2          7500            7600            100
```

### Khi nào lag tăng?

```
Lag tăng = Consumer xử lý chậm hơn Producer ghi

Giải pháp:
  1. Scale out consumer (thêm instances, nhưng không được > num_partitions)
  2. Tăng số partitions (cần rebalance)
  3. Optimize consumer logic (batch processing, async I/O)
  4. Tăng fetch.min.bytes và fetch.max.wait.ms để batch lớn hơn
```

---

## 5. Static Group Membership

Vấn đề: Consumer restart (deploy mới) → Rebalance → Downtime

```
Normal behavior:
  Consumer 1 restart (30s deploy)
    → Leave group → Rebalance → Consumer 1 rejoin → Rebalance lại
    → 2 lần rebalance mỗi restart!

Static membership:
  Consumer 1 có group.instance.id="consumer-1" (static ID)
    → Leave group → Kafka chờ session.timeout.ms
    → Consumer 1 rejoin với cùng ID
    → Không rebalance nếu quay lại đúng giờ!
```

```python
consumer = KafkaConsumer(
    'orders',
    group_id='payment-svc',
    group_instance_id='payment-svc-pod-1',  # Stable ID (k8s pod name)
    session_timeout_ms=60000  # Tăng lên để chờ pod restart
)
```

---

## 6. Bài toán thực hành

### Scenario: Giám sát Consumer Lag với Alert

```bash
# Script check lag và alert
#!/bin/bash
THRESHOLD=1000

LAG=$(kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-svc \
  --describe \
  | awk 'NR>1 {sum += $6} END {print sum}')

if [ "$LAG" -gt "$THRESHOLD" ]; then
  echo "ALERT: Consumer lag $LAG > threshold $THRESHOLD"
  # Gửi alert Slack/PagerDuty
fi
```

### Scenario: Replay từ thời điểm bị lỗi

```bash
# Phát hiện: payment-svc xử lý sai từ 14:00 đến 15:00 ngày hôm nay
# Cần replay lại toàn bộ orders trong khung giờ đó

# 1. Dừng consumer group
kubectl scale deployment payment-svc --replicas=0

# 2. Reset offset về 14:00
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group payment-svc-replay \  # Dùng group mới để không ảnh hưởng prod
  --topic orders \
  --reset-offsets \
  --to-datetime "2024-01-15T14:00:00.000" \
  --execute

# 3. Chạy consumer với logic đã fix
kubectl scale deployment payment-svc --replicas=3
```

---

## Tóm tắt

```
Consumer Group:
  ✓ Load balancing — phân tải sang nhiều instances
  ✓ Fault tolerance — instance fail → rebalance sang instance còn lại
  ✓ Scalability — thêm consumer để tăng throughput (tối đa = num_partitions)

Offset Management:
  ✓ Auto commit — đơn giản nhưng có thể duplicate hoặc mất message
  ✓ Manual commit — kiểm soát tốt hơn, khuyến nghị cho production
  ✓ Reset offset — replay data từ bất kỳ thời điểm nào

Rebalance:
  ✓ Eager — đơn giản nhưng dừng xử lý trong khi rebalance
  ✓ Cooperative — incremental, ít downtime hơn (khuyến nghị)
  ✓ Static membership — giảm rebalance khi deploy
```

**Bước tiếp theo:** `docs/05-delivery-guarantees.md` — At-most-once, At-least-once, Exactly-once.
