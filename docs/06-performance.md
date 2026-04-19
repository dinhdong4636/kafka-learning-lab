# Performance Tuning & Benchmarking

## 1. Kafka throughput benchmark

### Built-in tools

```bash
# Producer benchmark
kafka-producer-perf-test.sh \
  --topic perf-test \
  --num-records 1000000 \
  --record-size 1024 \        # 1KB per message
  --throughput -1 \           # Không giới hạn, chạy hết tốc độ
  --producer-props \
    bootstrap.servers=localhost:9092 \
    acks=all \
    compression.type=snappy

# Output mẫu:
# 1000000 records sent, 245678.9 records/sec (239.92 MB/sec),
# 2.3 ms avg latency, 78 ms max latency.

# Consumer benchmark
kafka-consumer-perf-test.sh \
  --bootstrap-server localhost:9092 \
  --topic perf-test \
  --messages 1000000 \
  --threads 1

# Output mẫu:
# data.consumed.in.MB: 976.5625
# MB.sec: 312.45
# nMsg.sec: 320000.00
```

---

## 2. Producer Tuning

### Throughput tối đa

```yaml
# Gom nhiều messages thành 1 request
batch.size=65536            # 64KB (mặc định 16KB)
linger.ms=20                # Chờ 20ms để gom batch

# Nén
compression.type=lz4        # lz4 nhanh nhất; snappy cân bằng; gzip nhỏ nhất

# Buffer
buffer.memory=67108864      # 64MB buffer (mặc định 32MB)

# Parallel sends
max.in.flight.requests.per.connection=5  # Tối đa với idempotence

# Ví dụ: 1KB messages, linger.ms=20
# Batch 64KB = 64 messages per batch
# 20ms per batch = 50 batches/second
# Throughput = 50 × 64 = 3200 msg/s per connection
```

### Latency thấp nhất

```yaml
linger.ms=0                 # Gửi ngay, không chờ
batch.size=1                # Không batch
acks=1                      # Chỉ chờ leader
compression.type=none       # Không nén (tiết kiệm CPU)

# Tradeoff: Nhiều network round trips hơn → throughput thấp hơn
```

---

## 3. Consumer Tuning

```yaml
# Fetch nhiều hơn mỗi lần poll
fetch.min.bytes=65536       # Tối thiểu 64KB trước khi return
fetch.max.wait.ms=500       # Chờ tối đa 500ms nếu chưa đủ data
max.partition.fetch.bytes=1048576  # Tối đa 1MB mỗi partition mỗi fetch

# Xử lý batch lớn
max.poll.records=1000       # Tối đa 1000 records mỗi poll() call
max.poll.interval.ms=300000 # Phải poll lại trong 5 phút

# Session management
session.timeout.ms=45000
heartbeat.interval.ms=3000
```

### Consumer parallelism pattern

```python
# Pattern 1: Thread-per-partition (tối đa parallelism)
from concurrent.futures import ThreadPoolExecutor

def process_partition(partition, messages):
    for msg in messages:
        process(msg)

consumer = KafkaConsumer(
    'orders',
    max.poll.records=500
)

with ThreadPoolExecutor(max_workers=10) as executor:
    while True:
        records = consumer.poll(timeout_ms=100)
        futures = []
        for partition, messages in records.items():
            futures.append(executor.submit(process_partition, partition, messages))
        
        # Chờ tất cả threads xong trước khi commit
        for f in futures:
            f.result()
        
        consumer.commit()
```

---

## 4. Broker Tuning

### OS-level

```bash
# Tăng file descriptor limit
echo "* soft nofile 100000" >> /etc/security/limits.conf
echo "* hard nofile 100000" >> /etc/security/limits.conf

# Tăng vm.max_map_count cho Elasticsearch-style workloads
echo "vm.max_map_count=262144" >> /etc/sysctl.conf

# Disable swap (Kafka cần RAM ổn định)
swapoff -a
```

### Disk

```yaml
# Nhiều disk = nhiều throughput
log.dirs=/data/kafka-1,/data/kafka-2,/data/kafka-3

# Flush to disk (thường không cần, OS page cache đủ tốt)
log.flush.interval.messages=10000   # Flush sau 10K messages
log.flush.interval.ms=1000          # Hoặc sau 1 giây

# Segment size
log.segment.bytes=1073741824        # 1GB per segment (mặc định)
```

### Network

```yaml
# Socket buffers
socket.send.buffer.bytes=102400     # 100KB
socket.receive.buffer.bytes=102400  # 100KB

# Threads
num.network.threads=8               # Tăng nếu nhiều kết nối
num.io.threads=16                   # Tăng nếu I/O bound
```

---

## 5. JVM Tuning

```bash
# kafka-server-start.sh
export KAFKA_HEAP_OPTS="-Xmx6g -Xms6g"
export KAFKA_JVM_PERFORMANCE_OPTS="-server \
  -XX:+UseG1GC \
  -XX:MaxGCPauseMillis=20 \
  -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:+ExplicitGCInvokesConcurrent \
  -Djava.awt.headless=true"
```

**Lưu ý:** Kafka không nên dùng nhiều heap vì nó dựa vào OS page cache. 6GB heap là đủ cho hầu hết trường hợp.

---

## 6. Monitoring — Các metric quan trọng

### Broker metrics (JMX)

```
# Throughput
kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec
kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec
kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec

# Latency
kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce
kafka.network:type=RequestMetrics,name=TotalTimeMs,request=FetchConsumer

# Replication
kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions  # Phải = 0
kafka.server:type=ReplicaManager,name=OfflinePartitionsCount     # Phải = 0
kafka.controller:type=KafkaController,name=ActiveControllerCount # Phải = 1
```

### Consumer metrics

```
# Lag
kafka.consumer:type=consumer-fetch-manager-metrics,name=records-lag-max
kafka.consumer:type=consumer-fetch-manager-metrics,name=fetch-latency-avg
```

### Prometheus + Grafana

```yaml
# docker-compose.yml — thêm JMX exporter
kafka:
  environment:
    KAFKA_OPTS: "-javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=7071:/opt/jmx_exporter/kafka.yml"
  ports:
    - "7071:7071"  # Prometheus scrape endpoint
```

---

## 7. Bottleneck Identification

### Producer-side bottleneck

```
Symptoms:
  - High send latency
  - records-per-request-avg thấp
  - batch-size-avg thấp

Diagnosis:
  producer.metrics()['batch-size-avg']  # Nếu << batch.size → tăng linger.ms
  producer.metrics()['record-queue-time-avg']  # Nếu cao → network bottleneck

Fix:
  - Tăng linger.ms
  - Tăng batch.size
  - Bật compression
```

### Consumer-side bottleneck

```
Symptoms:
  - Consumer lag tăng liên tục
  - CPU của consumer cao
  - max.poll.interval.ms timeout

Diagnosis:
  - Đo thời gian xử lý per message
  - Kiểm tra downstream dependencies (DB, HTTP calls)

Fix:
  - Scale out consumers (thêm instances)
  - Tăng num_partitions
  - Optimize xử lý (async I/O, batch DB writes)
  - Tăng max.poll.records nếu xử lý batch hiệu quả hơn
```

### Broker-side bottleneck

```
Symptoms:
  - High disk I/O (iostat)
  - Under-replicated partitions
  - RequestHandlerAvgIdlePercent thấp

Diagnosis:
  - iostat -x 1 → disk utilization
  - top → CPU usage
  - sar -n DEV 1 → network bandwidth

Fix:
  - Thêm broker (scale out)
  - RAID striping nhiều disks
  - Tăng log.dirs để trải đều I/O
  - Tăng num.io.threads
```

---

## 8. Chạy benchmark trong lab

```bash
# Vào môi trường multi-broker
cd docker/multi-broker && docker compose up -d

# Tạo topic test
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --create --topic perf-test \
  --partitions 3 --replication-factor 3

# Producer benchmark: 1M messages, 1KB each
docker exec kafka-1 kafka-producer-perf-test.sh \
  --topic perf-test \
  --num-records 1000000 \
  --record-size 1024 \
  --throughput -1 \
  --producer-props bootstrap.servers=kafka-1:9092 acks=all

# Consumer benchmark
docker exec kafka-1 kafka-consumer-perf-test.sh \
  --bootstrap-server kafka-1:9092 \
  --topic perf-test \
  --messages 1000000

# Thử nghiệm với compression
docker exec kafka-1 kafka-producer-perf-test.sh \
  --topic perf-test \
  --num-records 1000000 \
  --record-size 1024 \
  --throughput -1 \
  --producer-props bootstrap.servers=kafka-1:9092 \
    acks=all compression.type=snappy

# So sánh throughput!
```
