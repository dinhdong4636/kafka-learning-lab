# Scenario 4: Real-time Analytics — Phân tích dữ liệu thời gian thực

## Bài toán

E-commerce cần dashboard real-time:
- Doanh thu theo phút
- Top sản phẩm bán chạy
- Số orders đang xử lý
- Alert khi error rate tăng đột biến

```
Cách cũ (Batch):
  Cron job mỗi 5 phút → Query DB → Tính toán → Cập nhật dashboard
  → Delay 5 phút, load DB cao vào peak time

Cách mới (Stream):
  Orders → Kafka → Stream Processor → Metrics DB → Dashboard
                         (real-time)  (InfluxDB/Redis)
  → Delay < 1 giây, không load production DB
```

## Kiến trúc

```
                    ┌──────────────────────────────────────┐
                    │              Kafka                    │
[Order Service] ───►│  Topic: orders (6 partitions)        │
                    │  Topic: payments (6 partitions)      │
                    └──────────────┬───────────────────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              ▼                    ▼                    ▼
    [Revenue Counter]    [Product Ranker]    [Error Monitor]
    (Consumer Group 1)   (Consumer Group 2)  (Consumer Group 3)
              │                    │                    │
              └────────────────────┼────────────────────┘
                                   ▼
                         [Redis / InfluxDB]
                                   │
                                   ▼
                         [Grafana Dashboard]
```

## Thực hành với Shell + Python

### 1. Setup và tạo data

```bash
cd docker/single-broker
docker compose up -d

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 6 \
  --replication-factor 1

# Generate order stream
cat > /tmp/gen_orders.sh << 'SCRIPT'
#!/bin/bash
PRODUCTS=("SKU-A" "SKU-B" "SKU-C" "SKU-D" "SKU-E")
PRICES=(50000 120000 75000 200000 35000)

i=0
while true; do
  PROD_IDX=$((RANDOM % 5))
  PROD=${PRODUCTS[$PROD_IDX]}
  PRICE=${PRICES[$PROD_IDX]}
  QTY=$((RANDOM % 3 + 1))
  TOTAL=$((PRICE * QTY))
  STATUS="completed"
  if [ $((RANDOM % 15)) -eq 0 ]; then STATUS="failed"; fi
  
  USER="user-$((RANDOM % 1000))"
  
  echo "${USER}|{\"order_id\":\"ord-$(printf '%06d' $i)\",\"user_id\":\"${USER}\",\"product\":\"${PROD}\",\"qty\":${QTY},\"total\":${TOTAL},\"status\":\"${STATUS}\",\"timestamp\":\"$(date -Iseconds)\"}"
  
  i=$((i+1))
  sleep 0.1  # 10 orders/second
done
SCRIPT

chmod +x /tmp/gen_orders.sh
/tmp/gen_orders.sh | docker exec -i kafka kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --property parse.key=true \
  --property key.separator="|" &
```

### 2. Consumer: Doanh thu real-time (terminal riêng)

```bash
# Tính doanh thu rolling 60 giây
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group revenue-counter \
  | python3 - << 'PYEOF'
import sys, json, time
from collections import defaultdict, deque

window = deque()  # (timestamp, amount)
WINDOW_SIZE = 60  # 60 seconds

for line in sys.stdin:
    try:
        order = json.loads(line.strip())
        if order.get('status') != 'completed':
            continue
        
        now = time.time()
        window.append((now, order['total']))
        
        # Remove old entries
        while window and now - window[0][0] > WINDOW_SIZE:
            window.popleft()
        
        revenue = sum(amt for _, amt in window)
        print(f"\r[{time.strftime('%H:%M:%S')}] Revenue last 60s: {revenue:,} VND | Orders: {len(window)}", end='', flush=True)
    except:
        pass
PYEOF
```

### 3. Consumer: Top sản phẩm (terminal riêng)

```bash
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group product-ranker \
  | python3 - << 'PYEOF'
import sys, json, time
from collections import Counter

counts = Counter()
last_print = time.time()

for line in sys.stdin:
    try:
        order = json.loads(line.strip())
        counts[order['product']] += order['qty']
        
        now = time.time()
        if now - last_print > 5:  # Print mỗi 5 giây
            print("\n=== TOP PRODUCTS (all time) ===")
            for product, qty in counts.most_common(5):
                bar = "█" * min(qty // 5, 30)
                print(f"  {product}: {bar} {qty}")
            last_print = now
    except:
        pass
PYEOF
```

### 4. Consumer: Error rate monitor + Alert

```bash
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group error-monitor \
  | python3 - << 'PYEOF'
import sys, json, time
from collections import deque

window = deque()  # (timestamp, is_error)
WINDOW_SIZE = 60
ALERT_THRESHOLD = 0.10  # 10% error rate

for line in sys.stdin:
    try:
        order = json.loads(line.strip())
        now = time.time()
        is_error = order.get('status') == 'failed'
        
        window.append((now, is_error))
        
        # Cleanup old entries
        while window and now - window[0][0] > WINDOW_SIZE:
            window.popleft()
        
        if not window:
            continue
            
        total = len(window)
        errors = sum(1 for _, e in window if e)
        error_rate = errors / total
        
        status = "🚨 ALERT" if error_rate > ALERT_THRESHOLD else "  OK   "
        print(f"\r[{time.strftime('%H:%M:%S')}] {status} | Error rate: {error_rate:.1%} ({errors}/{total})", end='', flush=True)
        
        if error_rate > ALERT_THRESHOLD:
            print(f"\n*** HIGH ERROR RATE: {error_rate:.1%} > {ALERT_THRESHOLD:.0%} threshold! ***")
    except:
        pass
PYEOF
```

---

## Pattern: Tumbling Window vs Sliding Window

```
Tumbling Window (không overlap):
  │──── 0:00-1:00 ────│──── 1:00-2:00 ────│──── 2:00-3:00 ────│
  Dùng cho: hourly/daily aggregates, billing

Sliding Window (overlap, di chuyển liên tục):
  │── 0:00-1:00 ──│
        │── 0:01-1:01 ──│
              │── 0:02-1:02 ──│
  Dùng cho: rolling averages, anomaly detection

Session Window (dựa trên activity):
  │─user active─│  (gap)  │──user active──│
  Dùng cho: user session analytics
```

---

## Pattern: Aggregation với Group By

```bash
# Tính tổng doanh thu PER PRODUCT, cập nhật real-time
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group product-revenue \
  | python3 - << 'PYEOF'
import sys, json, time
from collections import defaultdict

revenue_by_product = defaultdict(int)
last_print = time.time()

for line in sys.stdin:
    try:
        order = json.loads(line.strip())
        if order.get('status') == 'completed':
            revenue_by_product[order['product']] += order['total']
        
        now = time.time()
        if now - last_print > 3:
            print(f"\n[{time.strftime('%H:%M:%S')}] Revenue by Product:")
            for prod, rev in sorted(revenue_by_product.items(), key=lambda x: -x[1]):
                print(f"  {prod}: {rev:,} VND")
            last_print = now
    except Exception as e:
        pass
PYEOF
```

---

## Bài tập nâng cao

1. **Anomaly Detection:** Alert khi doanh thu của 1 phút giảm > 50% so với trung bình 10 phút trước
2. **Cohort Analysis:** Group orders theo giờ trong ngày, tìm peak hours
3. **Funnel Analysis:** Với 3 events (page_view, add_to_cart, purchase), tính conversion rate
4. **Churn Prediction:** Nếu user không mua hàng trong 30 phút sau khi add to cart → "abandoned cart" event
