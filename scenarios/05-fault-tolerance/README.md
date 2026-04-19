# Scenario 5: Fault Tolerance — Thử nghiệm chịu lỗi

## Mục tiêu

Chứng minh thực tế rằng Kafka cluster vẫn hoạt động khi broker bị lỗi.

## Chuẩn bị

```bash
cd docker/multi-broker
docker compose up -d

# Đợi cluster sẵn sàng
docker compose ps

# Tạo topic với RF=3
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --create \
  --topic fault-test \
  --partitions 3 \
  --replication-factor 3

# Xem phân bổ ban đầu
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic fault-test
```

Output mẫu:
```
Topic: fault-test  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
Topic: fault-test  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
Topic: fault-test  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
```

---

## Thử nghiệm 1: Broker Failure & Auto-recovery

### Bước 1: Chạy producer liên tục

```bash
# Terminal 1: Producer gửi messages liên tục
docker exec kafka-1 bash -c '
  i=0
  while true; do
    echo "message-$i:$(date +%T)" | kafka-console-producer.sh \
      --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
      --topic fault-test
    i=$((i+1))
    sleep 1
  done
'
```

### Bước 2: Chạy consumer

```bash
# Terminal 2: Consumer đọc
docker exec kafka-1 kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --topic fault-test \
  --group fault-test-group
```

### Bước 3: Kill broker 1 (leader của P0)

```bash
# Terminal 3: Kill broker
docker stop kafka-1

# Ngay lập tức xem điều gì xảy ra ở Terminal 2
# Consumer vẫn nhận messages — chỉ có 1-2 giây gián đoạn!
```

### Bước 4: Kiểm tra leader election

```bash
# Xem leader mới của P0
docker exec kafka-2 kafka-topics.sh \
  --bootstrap-server kafka-2:9092 \
  --describe \
  --topic fault-test

# Output mới:
# Partition: 0  Leader: 2  Replicas: 1,2,3  Isr: 2,3  ← Leader mới là broker 2!
#                                                        ← Broker 1 đã out of ISR
```

### Bước 5: Phục hồi broker 1

```bash
docker start kafka-1

# Đợi broker 1 sync lại
sleep 30

docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic fault-test

# ISR sẽ trở lại: 1,2,3
```

---

## Thử nghiệm 2: Split-brain — 2 trên 3 broker sống

### Setup

```bash
# Kill broker 1 và broker 2 — chỉ còn broker 3
docker stop kafka-1 kafka-2

# Cluster vẫn hoạt động! (quorum = 2/3, còn 1/3 nhưng...)
# Với min.insync.replicas=2, write sẽ FAIL vì ISR < 2

# Test write
echo "test" | docker exec -i kafka-3 kafka-console-producer.sh \
  --bootstrap-server kafka-3:9092 \
  --topic fault-test \
  --producer-property acks=all

# → NotEnoughReplicasException! Đúng behavior.

# Consumer vẫn đọc được (read không yêu cầu ISR)
docker exec kafka-3 kafka-console-consumer.sh \
  --bootstrap-server kafka-3:9092 \
  --topic fault-test \
  --from-beginning \
  --max-messages 10
```

---

## Thử nghiệm 3: Consumer Rebalancing

### Setup

```bash
# Terminal 1: Consumer 1
docker exec kafka-1 kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic fault-test \
  --group rebalance-test \
  --property print.partition=true

# Terminal 2: Consumer 2 join
docker exec kafka-2 kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic fault-test \
  --group rebalance-test \
  --property print.partition=true

# Quan sát: Rebalance xảy ra, partitions được chia đều!
# Consumer 1 nhường 1 partition cho Consumer 2

# Terminal 3: Consumer 3 join
docker exec kafka-3 kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic fault-test \
  --group rebalance-test \
  --property print.partition=true

# Bây giờ mỗi consumer xử lý 1 partition

# Kill Consumer 2 (Ctrl+C ở Terminal 2)
# Consumer 1 và 3 sẽ rebalance nhận lại partition của Consumer 2
```

---

## Thử nghiệm 4: Network Partition (giả lập)

```bash
# Giả lập network slow bằng tc (traffic control)
# Thêm 500ms delay vào kafka-2

docker exec -u root kafka-2 bash -c \
  "apt-get install -y iproute2 && tc qdisc add dev eth0 root netem delay 500ms"

# Quan sát: kafka-2 bị loại khỏi ISR sau một thời gian
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic fault-test
# ISR sẽ là 1,3 (không còn 2)

# Xóa delay
docker exec -u root kafka-2 tc qdisc del dev eth0 root

# kafka-2 tự động join lại ISR sau khi sync
```

---

## Thử nghiệm 5: Producer Retry và Idempotency

```bash
# Terminal 1: Chạy idempotent producer
docker exec kafka-1 bash -c '
  kafka-producer-perf-test.sh \
    --topic fault-test \
    --num-records 10000 \
    --record-size 100 \
    --throughput 100 \
    --producer-props \
      bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
      acks=all \
      enable.idempotence=true \
      retries=10
'

# Terminal 2: Kill broker 1 ở giữa chừng
sleep 5 && docker stop kafka-1

# Producer sẽ retry và hoàn thành KHÔNG có duplicate!
# Sau khi xong, đếm số messages
docker exec kafka-2 kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server kafka-2:9092 \
  --topic fault-test \
  --time -1
```

---

## Checklist kết quả mong đợi

| Thử nghiệm | Kết quả mong đợi |
|-----------|-----------------|
| Kill 1/3 broker | Cluster tiếp tục read/write sau < 10s |
| Kill 2/3 broker | Read OK, Write fail (NotEnoughReplicas) |
| Consumer crash | Rebalance, partitions được nhận bởi còn lại |
| Network delay | Broker bị loại ISR, tự join lại khi phục hồi |
| Producer + broker failure | Retry thành công, không duplicate (idempotent) |

---

## Quan sát thêm

```bash
# Xem controller hiện tại
docker exec kafka-1 kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:9092 \
  describe --status

# Xem ISR của tất cả partitions
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  | grep "Isr:"

# Xem consumer group lag
docker exec kafka-1 kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092 \
  --all-groups \
  --describe
```
