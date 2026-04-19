# Scenario 2: Log Aggregation — Thu gom log phân tán

## Bài toán

Bạn có 50 microservices, mỗi service chạy 5 instances. Tổng cộng 250 processes đang sinh log. Làm sao tập trung log về một chỗ để:
- Debug incident
- Phân tích access patterns
- Tính toán error rate
- Trace request cross-service

```
TRƯỚC (không có Kafka):
  Service A (5 instances) → Log files trên 5 servers khác nhau
  Service B (5 instances) → Log files trên 5 servers khác nhau
  ...
  
  Để debug: phải SSH vào từng server, grep log → MẤT THỜI GIAN

SAU (với Kafka):
  Service A (5 instances) → logs topic → Elasticsearch → Kibana
                                       → S3 (long-term storage)
                                       → Alerting service
```

## Kiến trúc

```
┌─────────────────────────────────────────────────────┐
│                   Microservices                      │
│                                                      │
│  [Service A] [Service B] [Service C] ... [Service N] │
│       │           │           │               │      │
│       └───────────┴───────────┴───────────────┘      │
└────────────────────────┬────────────────────────────┘
                         │ Log entries
                         ▼
              ┌──────────────────────┐
              │   Kafka              │
              │   Topic: app-logs    │
              │   (6 partitions)     │
              │   Key: service_name  │
              └──────────────────────┘
                    │        │        │
                    ▼        ▼        ▼
              [Elastic]  [S3 Sink] [Alert
              [search]  [Connect] [Service]
              [+Kibana]
```

## Thực hành

### 1. Setup

```bash
cd docker/single-broker
docker compose up -d

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic app-logs \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=86400000 \  # Giữ 1 ngày
  --config retention.bytes=1073741824  # Hoặc 1GB
```

### 2. Simulate multiple services logging

```bash
# Script giả lập 3 services ghi log đồng thời
cat > /tmp/simulate_logs.sh << 'SCRIPT'
#!/bin/bash

BROKER="localhost:9092"
TOPIC="app-logs"

log_entry() {
  local service=$1
  local level=$2
  local message=$3
  echo "${service}|{\"service\":\"${service}\",\"level\":\"${level}\",\"message\":\"${message}\",\"timestamp\":\"$(date -Iseconds)\",\"trace_id\":\"$(cat /proc/sys/kernel/random/uuid 2>/dev/null || uuidgen)\"}"
}

# Service A: API Gateway
(while true; do
  log_entry "api-gateway" "INFO" "GET /api/orders 200 45ms"
  log_entry "api-gateway" "INFO" "POST /api/checkout 201 120ms"
  if [ $((RANDOM % 10)) -eq 0 ]; then
    log_entry "api-gateway" "ERROR" "Upstream timeout: payment-service"
  fi
  sleep 0.5
done) | docker exec -i kafka kafka-console-producer.sh \
  --bootstrap-server $BROKER \
  --topic $TOPIC \
  --property parse.key=true \
  --property key.separator="|" &

# Service B: Order Service  
(while true; do
  log_entry "order-service" "INFO" "Order created: ord-$(( RANDOM % 1000 ))"
  log_entry "order-service" "DEBUG" "DB query: 12ms"
  sleep 0.8
done) | docker exec -i kafka kafka-console-producer.sh \
  --bootstrap-server $BROKER \
  --topic $TOPIC \
  --property parse.key=true \
  --property key.separator="|" &

# Service C: Payment Service
(while true; do
  log_entry "payment-service" "INFO" "Payment processed: $$(( RANDOM % 5000000 ))VND"
  if [ $((RANDOM % 20)) -eq 0 ]; then
    log_entry "payment-service" "WARN" "Slow payment gateway: 3500ms"
  fi
  sleep 1.2
done) | docker exec -i kafka kafka-console-producer.sh \
  --bootstrap-server $BROKER \
  --topic $TOPIC \
  --property parse.key=true \
  --property key.separator="|" &

echo "Log simulation running. Press Ctrl+C to stop."
wait
SCRIPT

chmod +x /tmp/simulate_logs.sh
/tmp/simulate_logs.sh
```

### 3. Consumer 1: Real-time monitoring (ERROR filter)

```bash
# Terminal khác: Chỉ hiện ERROR logs
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic app-logs \
  --group error-monitor \
  --property print.key=true | \
  grep '"ERROR"'
```

### 4. Consumer 2: Audit log (tất cả logs của service cụ thể)

```bash
# Chỉ đọc logs của api-gateway
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic app-logs \
  --group api-gateway-audit \
  --from-beginning | \
  python3 -c "
import sys, json
for line in sys.stdin:
    try:
        log = json.loads(line.strip())
        if log.get('service') == 'api-gateway':
            print(f\"{log['timestamp']} [{log['level']}] {log['message']}\")
    except:
        pass
"
```

### 5. Replay logs từ 1 giờ trước

```bash
# Rất hay dùng khi incident xảy ra và cần điều tra sau

# Reset offset về thời điểm cụ thể
docker exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group incident-investigation \
  --topic app-logs \
  --reset-offsets \
  --to-datetime "2024-01-15T09:00:00.000" \
  --execute

# Đọc lại từ đó
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic app-logs \
  --group incident-investigation \
  --property print.timestamp=true
```

---

## Pattern: Structured Logging với Schema

Thay vì free-text, dùng JSON schema nhất quán:

```json
{
  "service": "payment-service",
  "version": "2.3.1",
  "level": "ERROR",
  "message": "Payment gateway timeout",
  "trace_id": "abc-123-def",
  "span_id": "456-ghi",
  "user_id": "user-789",
  "order_id": "ord-321",
  "duration_ms": 5001,
  "timestamp": "2024-01-15T10:30:00.123Z",
  "host": "pod-payment-7f4d9c-xvp2k",
  "env": "production"
}
```

Với schema nhất quán, consumer có thể:
- Filter theo bất kỳ field nào
- Aggregate metrics (average duration, error rate)
- Build distributed traces từ trace_id/span_id

---

## Bài tập

1. Viết consumer đếm số lượng ERROR per service trong 1 phút gần nhất
2. Viết consumer tính average response time của api-gateway
3. Thêm `alert-service` consumer: khi error rate > 5% trong 1 phút, print ALERT
4. Simulate incident: tăng error rate lên 50% từ payment-service

## Code mẫu

Xem `examples/python/log_aggregation.py`
