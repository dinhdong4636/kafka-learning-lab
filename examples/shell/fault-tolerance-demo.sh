#!/bin/bash
# ============================================================
# Fault Tolerance Demo Script
# Chạy từng bước để thấy Kafka cluster tự phục hồi
#
# Yêu cầu: cd docker/multi-broker && docker compose up -d
# ============================================================

set -e

BOLD='\033[1m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
RESET='\033[0m'

step() { echo -e "\n${BOLD}${GREEN}▶ STEP $1: $2${RESET}"; }
info() { echo -e "  ${YELLOW}$1${RESET}"; }
wait_key() { echo -e "\n  ${BOLD}Press ENTER to continue...${RESET}"; read; }

clear
echo -e "${BOLD}=============================="
echo -e " Kafka Fault Tolerance Demo"
echo -e "==============================${RESET}"
echo ""
echo "Môi trường: 3 brokers, RF=3, min.insync.replicas=2"
echo "Kịch bản: Kill từng broker và quan sát cluster tự phục hồi"
wait_key

# ─────────────────────────────────────────────────────────────
step 1 "Kiểm tra cluster ban đầu"
# ─────────────────────────────────────────────────────────────

info "Tạo test topic..."
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --create --topic ft-demo \
  --partitions 3 --replication-factor 3 \
  2>/dev/null || info "Topic đã tồn tại"

info "Phân bổ partition ban đầu:"
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe --topic ft-demo

wait_key

# ─────────────────────────────────────────────────────────────
step 2 "Gửi 100 messages"
# ─────────────────────────────────────────────────────────────

info "Producing 100 messages với acks=all..."
docker exec kafka-1 bash -c '
for i in $(seq 1 100); do
  echo "msg-$i:$(date +%T)"
done | kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic ft-demo \
  --producer-property acks=all
'
info "Done! Kiểm tra offset:"
docker exec kafka-1 kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server kafka-1:9092 \
  --topic ft-demo --time -1

wait_key

# ─────────────────────────────────────────────────────────────
step 3 "Kill Broker 1 — Leader của P0"
# ─────────────────────────────────────────────────────────────

info "Trạng thái trước khi kill:"
docker exec kafka-2 kafka-topics.sh \
  --bootstrap-server kafka-2:9092 \
  --describe --topic ft-demo

echo ""
info "Killing kafka-1..."
docker stop kafka-1

info "Chờ 5 giây để leader election xảy ra..."
sleep 5

info "Trạng thái SAU khi kill broker-1:"
docker exec kafka-2 kafka-topics.sh \
  --bootstrap-server kafka-2:9092 \
  --describe --topic ft-demo

info ""
info "Ghi chú:"
info "- Leader của P0 đã chuyển sang broker khác (2 hoặc 3)"
info "- ISR không còn chứa broker 1"
info "- Cluster VẪN READ/WRITE được!"

wait_key

# ─────────────────────────────────────────────────────────────
step 4 "Verify: Cluster vẫn hoạt động bình thường"
# ─────────────────────────────────────────────────────────────

info "Gửi thêm 50 messages (broker-1 đã down)..."
docker exec kafka-2 bash -c '
for i in $(seq 101 150); do
  echo "msg-$i-after-failure:$(date +%T)"
done | kafka-console-producer.sh \
  --bootstrap-server kafka-2:9092,kafka-3:9092 \
  --topic ft-demo \
  --producer-property acks=all
'

info "Đọc messages từ consumer:"
docker exec kafka-2 kafka-console-consumer.sh \
  --bootstrap-server kafka-2:9092 \
  --topic ft-demo \
  --from-beginning \
  --max-messages 5 \
  --timeout-ms 5000

info ""
info "Consumer đọc được! Tổng offset sau failover:"
docker exec kafka-2 kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server kafka-2:9092 \
  --topic ft-demo --time -1

wait_key

# ─────────────────────────────────────────────────────────────
step 5 "Phục hồi Broker 1"
# ─────────────────────────────────────────────────────────────

info "Khởi động lại kafka-1..."
docker start kafka-1

info "Chờ broker-1 sync và join lại ISR (30 giây)..."
for i in $(seq 1 6); do
  sleep 5
  echo -n "  [$((i*5))s] ISR status: "
  docker exec kafka-1 kafka-topics.sh \
    --bootstrap-server kafka-1:9092 \
    --describe --topic ft-demo 2>/dev/null \
    | grep "Isr:" | head -1 | awk '{print $NF}' || echo "connecting..."
done

info ""
info "Trạng thái cuối cùng:"
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe --topic ft-demo

wait_key

# ─────────────────────────────────────────────────────────────
step 6 "Kiểm tra không mất message"
# ─────────────────────────────────────────────────────────────

info "Đếm tổng số messages..."
TOTAL=$(docker exec kafka-1 kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server kafka-1:9092 \
  --topic ft-demo --time -1 \
  | awk -F: '{sum += $3} END {print sum}')

echo ""
echo -e "  ${BOLD}Tổng số messages: ${GREEN}${TOTAL}${RESET}"
echo -e "  Mong đợi: ${BOLD}150${RESET} (100 trước + 50 sau failure)"

if [ "$TOTAL" -eq "150" ]; then
  echo -e "\n  ${GREEN}✓ PASSED: Không mất message!${RESET}"
else
  echo -e "\n  ${RED}✗ Số message không khớp${RESET}"
fi

echo ""
echo -e "${BOLD}=============================="
echo -e " Demo hoàn thành!"
echo -e "==============================${RESET}"
echo ""
echo "Tóm tắt:"
echo "  ✓ Kill 1/3 broker → Cluster tự phục hồi trong < 10 giây"
echo "  ✓ Write/Read vẫn hoạt động sau broker failure"
echo "  ✓ Broker phục hồi tự động join lại ISR"
echo "  ✓ Zero data loss với acks=all + RF=3"
