#!/bin/bash
# ============================================================
# Kafka CLI Cheatsheet
# Dùng với: docker exec kafka-1 <command>
# Hoặc đặt alias: alias k1='docker exec kafka-1'
# ============================================================

BROKER="kafka-1:9092"
# Nếu dùng single-broker: BROKER="localhost:9092"

# ── Topics ──────────────────────────────────────────────────

# Tạo topic
kafka-topics.sh --bootstrap-server $BROKER \
  --create --topic my-topic \
  --partitions 3 \
  --replication-factor 3

# Tạo topic với config tùy chỉnh
kafka-topics.sh --bootstrap-server $BROKER \
  --create --topic my-topic \
  --partitions 6 \
  --replication-factor 3 \
  --config retention.ms=604800000 \
  --config retention.bytes=1073741824 \
  --config cleanup.policy=compact

# Liệt kê topics
kafka-topics.sh --bootstrap-server $BROKER --list

# Xem chi tiết topic (partitions, leaders, ISR)
kafka-topics.sh --bootstrap-server $BROKER \
  --describe --topic my-topic

# Xem tất cả topics
kafka-topics.sh --bootstrap-server $BROKER \
  --describe

# Thay đổi số partitions (chỉ tăng được, không giảm)
kafka-topics.sh --bootstrap-server $BROKER \
  --alter --topic my-topic \
  --partitions 9

# Xóa topic
kafka-topics.sh --bootstrap-server $BROKER \
  --delete --topic my-topic

# ── Producer ────────────────────────────────────────────────

# Gửi message đơn giản
echo "hello kafka" | kafka-console-producer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic

# Gửi với key (key|value format)
kafka-console-producer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --property parse.key=true \
  --property key.separator="|" << 'EOF'
user-1|{"action":"login","ts":"2024-01-15"}
user-2|{"action":"purchase","ts":"2024-01-15"}
user-1|{"action":"logout","ts":"2024-01-15"}
EOF

# Gửi với acks=all (đảm bảo không mất)
kafka-console-producer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --producer-property acks=all \
  --property parse.key=true \
  --property key.separator=":"

# ── Consumer ────────────────────────────────────────────────

# Đọc từ đầu
kafka-console-consumer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --from-beginning

# Đọc N messages rồi dừng
kafka-console-consumer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --from-beginning \
  --max-messages 10

# Đọc với key, partition, offset, timestamp
kafka-console-consumer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --property print.timestamp=true \
  --property key.separator=" | "

# Đọc từ partition cụ thể
kafka-console-consumer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --partition 0 \
  --offset 100  # Bắt đầu từ offset 100

# Đọc với Consumer Group
kafka-console-consumer.sh \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --group my-consumer-group

# ── Consumer Groups ─────────────────────────────────────────

# Liệt kê tất cả consumer groups
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --list

# Xem chi tiết group (offset, lag)
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --group my-consumer-group \
  --describe

# Xem tất cả groups và lag
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --all-groups \
  --describe

# Reset offset về đầu
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-earliest \
  --execute

# Reset về thời điểm cụ thể
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --to-datetime "2024-01-15T10:00:00.000" \
  --execute

# Reset lùi N messages
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --group my-consumer-group \
  --topic my-topic \
  --reset-offsets \
  --shift-by -100 \
  --execute

# Xóa consumer group (phải dừng consumers trước)
kafka-consumer-groups.sh \
  --bootstrap-server $BROKER \
  --delete \
  --group my-consumer-group

# ── Offset & Metadata ────────────────────────────────────────

# Xem offset cuối cùng của mỗi partition
kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --time -1  # -1 = latest, -2 = earliest

# Xem offset sớm nhất
kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server $BROKER \
  --topic my-topic \
  --time -2

# ── Cluster Info ─────────────────────────────────────────────

# Xem brokers trong cluster
kafka-broker-api-versions.sh \
  --bootstrap-server $BROKER

# Xem metadata cluster (KRaft mode)
kafka-metadata-quorum.sh \
  --bootstrap-server $BROKER \
  describe --status

# Xem log dirs trên mỗi broker
kafka-log-dirs.sh \
  --bootstrap-server $BROKER \
  --topic-list my-topic \
  --describe

# ── Performance Test ─────────────────────────────────────────

# Producer throughput
kafka-producer-perf-test.sh \
  --topic perf-test \
  --num-records 1000000 \
  --record-size 1024 \
  --throughput -1 \
  --producer-props bootstrap.servers=$BROKER acks=all

# Consumer throughput
kafka-consumer-perf-test.sh \
  --bootstrap-server $BROKER \
  --topic perf-test \
  --messages 1000000

# ── Config ───────────────────────────────────────────────────

# Xem config của topic
kafka-configs.sh \
  --bootstrap-server $BROKER \
  --entity-type topics \
  --entity-name my-topic \
  --describe

# Thay đổi config topic
kafka-configs.sh \
  --bootstrap-server $BROKER \
  --entity-type topics \
  --entity-name my-topic \
  --alter \
  --add-config retention.ms=86400000

# Xóa config (trở về default)
kafka-configs.sh \
  --bootstrap-server $BROKER \
  --entity-type topics \
  --entity-name my-topic \
  --alter \
  --delete-config retention.ms

# ── Leader Election ──────────────────────────────────────────

# Trigger preferred leader election (sau khi broker phục hồi)
kafka-leader-election.sh \
  --bootstrap-server $BROKER \
  --election-type PREFERRED \
  --all-topic-partitions

# ── Useful Aliases ───────────────────────────────────────────
# Thêm vào ~/.bashrc:
#
# alias kbroker='docker exec kafka-1'
# alias ktopics='docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092'
# alias kgroups='docker exec kafka-1 kafka-consumer-groups.sh --bootstrap-server kafka-1:9092'
# alias kproduce='docker exec -i kafka-1 kafka-console-producer.sh --bootstrap-server kafka-1:9092'
# alias kconsume='docker exec kafka-1 kafka-console-consumer.sh --bootstrap-server kafka-1:9092'
