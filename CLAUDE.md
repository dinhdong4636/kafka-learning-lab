# CLAUDE.md — Kafka Learning Lab

File này được Claude Code đọc tự động khi mở project. Nó là "bộ nhớ di động" của dự án — hoạt động trên mọi máy, mọi tài khoản, miễn là có repo.

---

## Dự án này là gì

Môi trường **nghiên cứu + kiểm thử + học hỏi** về Apache Kafka. Đôi khi có ý tưởng cần triển khai nhanh. Không phải production code.

**Triết lý:**
- Giải thích **tại sao** trước **làm thế nào**
- Diagram ASCII để minh họa kiến trúc
- Mọi command phải chạy được ngay với `docker exec`
- Lý thuyết và thực hành đi song song trong cùng một tài liệu

---

## Trạng thái hiện tại

```
docs/
  01-core-concepts.md        ✓ done
  02-architecture.md         ✓ done
  03-partitioning.md         ✓ done
  04-consumer-groups.md      ✓ done
  05-delivery-guarantees.md  ✓ done
  06-performance.md          ✓ done

scenarios/
  01-event-streaming/        ✓ done  — Event Sourcing, log compaction
  02-log-aggregation/        ✓ done  — Thu gom log phân tán
  03-microservices/          ✓ done  — Saga choreography pattern
  04-realtime-analytics/     ✓ done  — Sliding window, dashboard
  05-fault-tolerance/        ✓ done  — Kill broker, leader election

docker/
  single-broker/             ✓ done  — Học cơ bản, port 9092 + UI 8080
  multi-broker/              ✓ done  — 3 brokers KRaft, RF=3
  full-stack/                ✓ done  — + Schema Registry + Kafka Connect

examples/
  python/producer_consumer_basic.py   ✓ done
  python/realtime_analytics.py        ✓ done
  shell/kafka-cli-cheatsheet.sh       ✓ done
  shell/fault-tolerance-demo.sh       ✓ done
```

**Chưa có:**
- Kafka Streams / ksqlDB (lý thuyết có nhắc, chưa có hands-on)
- Schema Registry hands-on
- Kafka Connect hands-on (source/sink connectors)
- Security (SASL, TLS, ACL)
- MirrorMaker2 / Multi-datacenter replication
- Monitoring stack (Prometheus + Grafana)

---

## Workflow

### Bắt đầu session mới

```bash
# 1. Pull code mới nhất
git pull

# 2. Kiểm tra trạng thái môi trường
docker ps | grep kafka

# 3. Nếu chưa có môi trường, chọn một:
cd docker/single-broker  && docker compose up -d   # học cơ bản
cd docker/multi-broker   && docker compose up -d   # phân tán
cd docker/full-stack     && docker compose up -d   # full

# 4. Mở Claude Code và tiếp tục
```

### Thêm nội dung mới

```
Khi thêm docs mới:
  - Đặt tên: XX-topic-name.md (số thứ tự tăng dần)
  - Cấu trúc: lý thuyết → diagram → ví dụ chạy được → bài tập

Khi thêm scenario mới:
  - Tạo thư mục: scenarios/NN-name/
  - Bắt buộc có: README.md với bài toán + thực hành step-by-step

Khi thêm docker env mới:
  - Tạo thư mục: docker/name/
  - Bắt buộc có: docker-compose.yml + healthcheck

Khi thêm example code:
  - Python: examples/python/
  - Shell:  examples/shell/
  - Docstring đầu file: mô tả ngắn + cách cài + cách chạy
```

### Commit convention

```
docs: add kafka streams hands-on
scenario: add schema-registry workflow
docker: add monitoring stack
example: add transactional producer python
fix: correct partition formula in 03-partitioning.md
```

### Kết thúc session

```bash
git add .
git commit -m "<type>: <mô tả ngắn>"
git push
```

---

## Quick start commands

```bash
# Single broker
cd docker/single-broker && docker compose up -d
# Kafka UI: http://localhost:8080

# Multi broker
cd docker/multi-broker && docker compose up -d

# Alias tiện lợi (thêm vào ~/.bashrc)
alias k1='docker exec kafka-1'
alias k1t='docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092'
alias k1g='docker exec kafka-1 kafka-consumer-groups.sh --bootstrap-server kafka-1:9092'

# Tạo topic nhanh
k1t --create --topic test --partitions 3 --replication-factor 3

# Xem cluster
k1t --describe
```

---

## Khi có ý tưởng cần triển khai nhanh

1. Tạo thư mục `scratch/` (gitignore hoặc commit tùy)
2. Viết nhanh trong `scratch/idea-name.md` hoặc `.py`
3. Nếu ý tưởng tốt → refactor vào đúng `scenarios/` hoặc `examples/`
4. Xóa `scratch/` trước khi push nếu không cần giữ

---

## Môi trường kỹ thuật

- Kafka: `apache/kafka:3.7.0` (KRaft mode, không cần ZooKeeper)
- Python client: `kafka-python`
- Kafka UI: `provectuslabs/kafka-ui`
- OS: Linux, shell bash
- Docker Compose v2
