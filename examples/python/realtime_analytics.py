"""
Real-time Analytics Consumer

Tính toán metrics từ order stream:
- Revenue per minute (sliding window)
- Top 5 products
- Error rate alert

Cài đặt:
  pip install kafka-python

Chạy:
  # Trước tiên: chạy producer_consumer_basic.py producer
  python realtime_analytics.py
"""

import json
import time
import threading
from collections import deque, Counter, defaultdict
from datetime import datetime

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC = 'demo-orders'
WINDOW_SECONDS = 60
ERROR_ALERT_THRESHOLD = 0.15  # 15%


class SlidingWindowMetrics:
    """Thread-safe sliding window cho time-based metrics"""

    def __init__(self, window_seconds: int):
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._events: deque = deque()  # (timestamp, data)

    def add(self, data: dict):
        now = time.time()
        with self._lock:
            self._events.append((now, data))
            self._cleanup(now)

    def _cleanup(self, now: float):
        while self._events and now - self._events[0][0] > self.window_seconds:
            self._events.popleft()

    def get_events(self) -> list:
        now = time.time()
        with self._lock:
            self._cleanup(now)
            return [data for _, data in self._events]


class RealtimeDashboard:
    def __init__(self):
        self.window = SlidingWindowMetrics(WINDOW_SECONDS)
        self.all_time_revenue = defaultdict(int)
        self.all_time_counts = Counter()
        self.total_orders = 0
        self._start_time = time.time()

    def process(self, order: dict):
        self.window.add(order)
        self.total_orders += 1

        if order.get('status') == 'completed':
            product = order.get('product', 'unknown')
            total = order.get('total', 0)
            self.all_time_revenue[product] += total
            self.all_time_counts[product] += order.get('qty', 1)

    def compute_metrics(self) -> dict:
        events = self.window.get_events()
        if not events:
            return {}

        total = len(events)
        completed = [e for e in events if e.get('status') == 'completed']
        failed = [e for e in events if e.get('status') == 'failed']

        revenue_window = sum(e.get('total', 0) for e in completed)
        error_rate = len(failed) / total if total > 0 else 0

        uptime = int(time.time() - self._start_time)

        return {
            'window_size': WINDOW_SECONDS,
            'events_in_window': total,
            'completed': len(completed),
            'failed': len(failed),
            'revenue_window': revenue_window,
            'error_rate': error_rate,
            'throughput': total / WINDOW_SECONDS,
            'total_orders': self.total_orders,
            'uptime_seconds': uptime,
        }

    def print_dashboard(self):
        metrics = self.compute_metrics()
        if not metrics:
            return

        now = datetime.now().strftime('%H:%M:%S')
        error_rate = metrics['error_rate']
        alert = " *** ALERT ***" if error_rate > ERROR_ALERT_THRESHOLD else ""

        print("\033[H\033[J", end='')  # Clear screen
        print(f"{'='*55}")
        print(f"  Kafka Real-time Dashboard  [{now}]")
        print(f"{'='*55}")
        print(f"  Uptime:       {metrics['uptime_seconds']}s")
        print(f"  Total Orders: {metrics['total_orders']:,}")
        print(f"  Throughput:   {metrics['throughput']:.1f} orders/sec")
        print()
        print(f"  Last {WINDOW_SECONDS}s Window:")
        print(f"  ├─ Orders:    {metrics['events_in_window']}")
        print(f"  ├─ Completed: {metrics['completed']}")
        print(f"  ├─ Failed:    {metrics['failed']}")
        print(f"  ├─ Revenue:   {metrics['revenue_window']:,} VND")
        print(f"  └─ Error Rate: {error_rate:.1%}{alert}")
        print()

        # Top products
        print("  Top Products (all time):")
        for i, (prod, rev) in enumerate(
            sorted(self.all_time_revenue.items(), key=lambda x: -x[1])[:5], 1
        ):
            bar_len = min(int(rev / 100000), 20)
            bar = '█' * bar_len
            print(f"  {i}. {prod:<15} {bar} {rev:,} VND")

        print(f"{'='*55}")


def run_consumer():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id='realtime-analytics',
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        max_poll_records=500,
    )

    dashboard = RealtimeDashboard()
    last_display = time.time()

    print(f"Analytics consumer started. Topic: {TOPIC}")
    print("Waiting for orders...\n")

    try:
        for message in consumer:
            order = message.value
            dashboard.process(order)

            # Cập nhật dashboard mỗi 2 giây
            now = time.time()
            if now - last_display >= 2:
                dashboard.print_dashboard()
                last_display = now

    except KeyboardInterrupt:
        print("\n\nStopping analytics consumer...")
        dashboard.print_dashboard()
    finally:
        consumer.close()


if __name__ == '__main__':
    run_consumer()
