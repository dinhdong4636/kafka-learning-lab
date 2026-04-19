# Kafka Learning Lab

Tài liệu học Kafka từ lý thuyết đến thực hành, tập trung vào khả năng **phân tán**, **chịu tải**, và các **use case thực tế**.

## Cấu trúc

```
kafka/
├── docs/                        # Lý thuyết chuyên sâu
│   ├── 01-core-concepts.md      # Khái niệm cốt lõi
│   ├── 02-architecture.md       # Kiến trúc hệ thống
│   ├── 03-partitioning.md       # Partition & Replication
│   ├── 04-consumer-groups.md    # Consumer Groups
│   ├── 05-delivery-guarantees.md# At-least-once, exactly-once
│   └── 06-performance.md        # Tuning & Benchmarking
│
├── scenarios/                   # Bài toán thực tế
│   ├── 01-event-streaming/      # Event Sourcing / CQRS
│   ├── 02-log-aggregation/      # Thu gom log phân tán
│   ├── 03-microservices/        # Tách ghép microservices
│   ├── 04-realtime-analytics/   # Phân tích real-time
│   └── 05-fault-tolerance/      # Thử nghiệm chịu lỗi
│
├── docker/                      # Môi trường thử nghiệm
│   ├── single-broker/           # 1 broker - học cơ bản
│   ├── multi-broker/            # 3 brokers - phân tán
│   └── full-stack/              # Kafka + Schema Registry + UI
│
└── examples/                    # Code mẫu
    ├── python/                  # Producer / Consumer Python
    └── shell/                   # CLI commands
```

## Lộ trình học

| Bước | Nội dung | File |
|------|----------|------|
| 1 | Hiểu Kafka là gì và tại sao cần nó | `docs/01-core-concepts.md` |
| 2 | Kiến trúc Broker, ZooKeeper/KRaft | `docs/02-architecture.md` |
| 3 | Partition, Replication, Leader | `docs/03-partitioning.md` |
| 4 | Consumer Groups & Offset | `docs/04-consumer-groups.md` |
| 5 | Đảm bảo tin nhắn (delivery semantics) | `docs/05-delivery-guarantees.md` |
| 6 | Thực hành môi trường single broker | `docker/single-broker/` |
| 7 | Thực hành môi trường multi broker | `docker/multi-broker/` |
| 8 | Chạy các scenario thực tế | `scenarios/` |
| 9 | Tuning & Performance | `docs/06-performance.md` |

## Khởi động nhanh

```bash
# Single broker (học cơ bản)
cd docker/single-broker && docker compose up -d

# Multi broker (thực hành phân tán)
cd docker/multi-broker && docker compose up -d

# Full stack với UI
cd docker/full-stack && docker compose up -d
# Mở http://localhost:8080 để xem Kafka UI
```
