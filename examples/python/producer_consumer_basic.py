"""
Ví dụ cơ bản: Producer và Consumer với kafka-python

Cài đặt:
  pip install kafka-python

Chạy:
  # Terminal 1: Producer
  python producer_consumer_basic.py producer

  # Terminal 2: Consumer
  python producer_consumer_basic.py consumer
"""

import sys
import json
import time
import random
from datetime import datetime

try:
    from kafka import KafkaProducer, KafkaConsumer
    from kafka.errors import KafkaError
except ImportError:
    print("Cài đặt: pip install kafka-python")
    sys.exit(1)

BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC = 'demo-orders'

# ── Producer ──────────────────────────────────────────────────────────────────

def run_producer():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        # Serialize value thành JSON bytes
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        # Serialize key thành bytes
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        # Đảm bảo message không mất
        acks='all',
        retries=3,
        # Batch để tăng throughput
        batch_size=16384,
        linger_ms=10,
    )

    products = ['SKU-Apple', 'SKU-Banana', 'SKU-Cherry', 'SKU-Durian']
    order_id = 1

    print(f"Producer started. Sending to topic '{TOPIC}'...")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            customer_id = f"cust-{random.randint(1, 100):03d}"
            product = random.choice(products)
            qty = random.randint(1, 5)
            price = random.randint(50000, 500000)

            order = {
                "order_id": f"ord-{order_id:06d}",
                "customer_id": customer_id,
                "product": product,
                "qty": qty,
                "total": price * qty,
                "status": "created",
                "timestamp": datetime.now().isoformat(),
            }

            # Gửi với key = customer_id
            # → Tất cả orders của cùng customer → cùng partition
            future = producer.send(
                TOPIC,
                key=customer_id,
                value=order
            )

            # Callback khi gửi xong (async)
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)

            print(f"Sent: [{customer_id}] order-{order_id:06d} | {product} ×{qty} | {price*qty:,} VND")

            order_id += 1
            time.sleep(0.5)

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()  # Gửi hết messages còn trong buffer
        producer.close()
        print("Producer closed.")


def on_send_success(record_metadata):
    print(f"  → Partition:{record_metadata.partition} Offset:{record_metadata.offset}")


def on_send_error(exc):
    print(f"  → ERROR: {exc}")


# ── Consumer ──────────────────────────────────────────────────────────────────

def run_consumer(group_id='demo-group'):
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        # Deserialize JSON bytes
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        key_deserializer=lambda k: k.decode('utf-8') if k else None,
        # Đọc từ đầu nếu group này chưa có offset
        auto_offset_reset='earliest',
        # Tắt auto commit — kiểm soát thủ công
        enable_auto_commit=False,
        # Batch nhận 100 records mỗi lần poll
        max_poll_records=100,
    )

    print(f"Consumer started (group: {group_id}). Waiting for messages...")
    print("Press Ctrl+C to stop.\n")

    total_processed = 0
    total_revenue = 0

    try:
        for message in consumer:
            order = message.value
            customer_id = message.key

            # Xử lý order
            total_processed += 1
            total_revenue += order.get('total', 0)

            print(
                f"[P{message.partition}|{message.offset}] "
                f"{customer_id}: {order['order_id']} | "
                f"{order['product']} | {order['total']:,} VND"
            )

            # Mỗi 10 messages, in summary và commit
            if total_processed % 10 == 0:
                print(f"\n--- Processed: {total_processed} | Revenue: {total_revenue:,} VND ---\n")
                consumer.commit()

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.commit()  # Commit offset cuối cùng
        consumer.close()
        print(f"\nFinal: Processed {total_processed} orders | Revenue: {total_revenue:,} VND")


# ── Idempotent Consumer ────────────────────────────────────────────────────────

def run_idempotent_consumer():
    """
    Consumer với deduplication — an toàn khi có duplicate messages (at-least-once)
    """
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id='idempotent-group',
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='earliest',
        enable_auto_commit=False,
    )

    processed_ids = set()  # In production: dùng Redis/DB

    print("Idempotent Consumer started...")

    for message in consumer:
        order = message.value
        order_id = order['order_id']

        if order_id in processed_ids:
            print(f"DUPLICATE skipped: {order_id}")
            continue

        # Xử lý
        print(f"Processing: {order_id}")
        processed_ids.add(order_id)

        consumer.commit()


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == '__main__':
    mode = sys.argv[1] if len(sys.argv) > 1 else 'help'

    if mode == 'producer':
        run_producer()
    elif mode == 'consumer':
        group = sys.argv[2] if len(sys.argv) > 2 else 'demo-group'
        run_consumer(group)
    elif mode == 'idempotent':
        run_idempotent_consumer()
    else:
        print("Usage:")
        print("  python producer_consumer_basic.py producer")
        print("  python producer_consumer_basic.py consumer [group-id]")
        print("  python producer_consumer_basic.py idempotent")
