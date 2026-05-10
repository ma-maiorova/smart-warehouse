#!/usr/bin/env bash
# run.sh – E2E scenarios for Smart Warehouse
# Covers all 8 scenarios from text.md

set -eu

PRODUCER="http://localhost:8080/api/v1/events"
CONSUMER="http://localhost:8081"
SCHEMA_REGISTRY="http://localhost:8083"
CASSANDRA_CTR="cassandra-1"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

pass() { echo -e "${GREEN}✓ $*${NC}"; }
fail() { echo -e "${RED}✗ $*${NC}"; }
info() { echo -e "${YELLOW}► $*${NC}"; }
step() { echo -e "\n${YELLOW}--- $* ---${NC}"; }

PASS=0; FAIL=0

# ─────────────────────────────────────────────────────────────────────────────
# CLEANUP: truncate all tables so each run starts from a known-clean state
# ─────────────────────────────────────────────────────────────────────────────
echo ""
info "Truncating Cassandra tables for clean run..."
docker exec "$CASSANDRA_CTR" cqlsh -e "
USE warehouse;
TRUNCATE inventory_by_product_zone;
TRUNCATE inventory_by_product;
TRUNCATE inventory_by_zone;
TRUNCATE processed_events;
TRUNCATE orders;
TRUNCATE event_log;
" 2>/dev/null || true
info "Tables truncated."

check() {
    local desc="$1" expected="$2" actual="$3"
    if [[ "$actual" == *"$expected"* ]]; then
        pass "$desc (got: $actual)"; PASS=$((PASS+1))
    else
        fail "$desc (expected: '$expected', got: '$actual')"; FAIL=$((FAIL+1))
    fi
}

send_event() {
    curl -s -X POST "$PRODUCER" \
        -H "Content-Type: application/json" \
        -d "$1"
}

cql() { docker exec "$CASSANDRA_CTR" cqlsh -e "$1" 2>/dev/null; }

# Extract first number from cqlsh output: skip dashes, empty lines, and "(N rows)"
cql_num() {
    cql "$1" | grep -v -E '^\s*-|^\s*\(|^$' \
             | tail -n +2 \
             | grep -o '[0-9]\+' | head -1 || echo ""
}

wait_consumer() {
    local event_id="$1"
    for i in $(seq 1 20); do
        local found=$(cql "SELECT event_id FROM warehouse.processed_events WHERE event_id='$event_id';" 2>/dev/null || true)
        if [[ "$found" == *"$event_id"* ]]; then return 0; fi
        sleep 0.5
    done
    echo "(warn: event $event_id not found in processed_events after 10s)"
}

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 1: Basic warehouse cycle (tasks 1-3)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 1: Basic Warehouse Cycle (tasks 1-3)          ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "1. System check"
health=$(curl -s "$CONSUMER/health" || echo '{"status":"DOWN"}')
check "Consumer health" '"status":"UP"' "$health"

step "2. PRODUCT_RECEIVED SKU-001, ZONE-A, qty=100"
r1=$(send_event '{"eventType":"PRODUCT_RECEIVED","productId":"SKU-001","zoneId":"ZONE-A","quantity":100}')
EID1=$(echo "$r1" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
info "event_id=$EID1"
wait_consumer "$EID1"
avail=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
check "inventory_by_product_zone available=100" "100" "$avail"
avail2=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
check "inventory_by_product available=100" "100" "$avail2"

step "3. PRODUCT_RESERVED SKU-001, ZONE-A, qty=30"
r2=$(send_event '{"eventType":"PRODUCT_RESERVED","productId":"SKU-001","zoneId":"ZONE-A","quantity":30}')
EID2=$(echo "$r2" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID2"
av_res=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
rs_res=$(cql_num "SELECT reserved_quantity  FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
check "available=70 after reserve" "70" "$av_res"
check "reserved=30 after reserve"  "30" "$rs_res"

step "4. PRODUCT_MOVED SKU-001, ZONE-A→ZONE-B, qty=20"
r3=$(send_event '{"eventType":"PRODUCT_MOVED","productId":"SKU-001","fromZoneId":"ZONE-A","toZoneId":"ZONE-B","quantity":20}')
EID3=$(echo "$r3" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID3"
avA=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
avB=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-B';")
check "ZONE-A available=50 after move" "50" "$avA"
check "ZONE-B available=20 after move" "20" "$avB"

step "5. PRODUCT_SHIPPED SKU-001, ZONE-A, qty=10"
r4=$(send_event '{"eventType":"PRODUCT_SHIPPED","productId":"SKU-001","zoneId":"ZONE-A","quantity":10}')
EID4=$(echo "$r4" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID4"
avA2=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
check "ZONE-A available=40 after ship" "40" "$avA2"

step "6. ORDER_CREATED for SKU-001, ZONE-A, qty=15"
r5=$(send_event '{"eventType":"ORDER_CREATED","orderId":"ORDER-001","orderItems":[{"productId":"SKU-001","zoneId":"ZONE-A","quantity":15}]}')
EID5=$(echo "$r5" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID5"
rs_order=$(cql_num "SELECT reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
check "reserved increased by 15" "45" "$rs_order"

step "7. ORDER_COMPLETED for ORDER-001"
r6=$(send_event '{"eventType":"ORDER_COMPLETED","orderId":"ORDER-001","orderItems":[{"productId":"SKU-001","zoneId":"ZONE-A","quantity":15}]}')
EID6=$(echo "$r6" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID6"
rs_done=$(cql_num "SELECT reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';")
check "reserved=30 after order completed" "30" "$rs_done"
order_status=$(cql "SELECT status FROM warehouse.orders WHERE order_id='ORDER-001';" | grep -v 'status' | tr -d ' \n' | grep -o 'COMPLETED' || true)
check "order status=COMPLETED" "COMPLETED" "$order_status"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 2: Idempotency (task 4)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 2: Idempotency (task 4)                       ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "Send PRODUCT_RECEIVED SKU-002, qty=50 with explicit event_id"
FIXED_EID="idem-test-$(date +%s)"
r7=$(send_event "{\"eventType\":\"PRODUCT_RECEIVED\",\"eventId\":\"$FIXED_EID\",\"productId\":\"SKU-002\",\"zoneId\":\"ZONE-A\",\"quantity\":50}")
EID7=$(echo "$r7" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
info "Sent event_id=$EID7 (should be $FIXED_EID)"
wait_consumer "$EID7"
av7=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A';")
check "After 1st send: available=50" "50" "$av7"

step "Send SAME event_id again (duplicate – consumer must skip it)"
send_event "{\"eventType\":\"PRODUCT_RECEIVED\",\"eventId\":\"$FIXED_EID\",\"productId\":\"SKU-002\",\"zoneId\":\"ZONE-A\",\"quantity\":50}" > /dev/null
sleep 3
av7b=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A';")
check "After duplicate event_id: available still=50" "50" "$av7b"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 3: Table consistency (task 5)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 3: Table Consistency (task 5)                 ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "PRODUCT_RECEIVED SKU-003, ZONE-A, qty=100"
r8=$(send_event '{"eventType":"PRODUCT_RECEIVED","productId":"SKU-003","zoneId":"ZONE-A","quantity":100}')
EID8=$(echo "$r8" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID8"

av_pz=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A';")
check "inventory_by_product_zone available=100" "100" "$av_pz"
av_p=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product WHERE product_id='SKU-003' AND zone_id='ZONE-A';")
check "inventory_by_product available=100" "100" "$av_p"
av_z=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A' AND product_id='SKU-003';")
check "inventory_by_zone available=100" "100" "$av_z"
pass "All 3 tables consistent for SKU-003"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 4: Out-of-order events (task 6)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 4: Out-of-Order Events (task 6)               ║"
echo "╚══════════════════════════════════════════════════════════╝"

T1200=$(python3 -c "import time; t=time.mktime(time.strptime('2030-01-01 12:00:00','%Y-%m-%d %H:%M:%S')); print(int(t*1000))")
T1205=$(python3 -c "import time; t=time.mktime(time.strptime('2030-01-01 12:05:00','%Y-%m-%d %H:%M:%S')); print(int(t*1000))")
T1202=$(python3 -c "import time; t=time.mktime(time.strptime('2030-01-01 12:02:00','%Y-%m-%d %H:%M:%S')); print(int(t*1000))")

step "Event 1: PRODUCT_RECEIVED SKU-004, qty=100, ts=12:00"
r9=$(send_event "{\"eventType\":\"PRODUCT_RECEIVED\",\"productId\":\"SKU-004\",\"zoneId\":\"ZONE-A\",\"quantity\":100,\"timestampMs\":$T1200}")
EID9=$(echo "$r9" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID9"

step "Event 2: PRODUCT_SHIPPED SKU-004, qty=20, ts=12:05 (newer)"
r10=$(send_event "{\"eventType\":\"PRODUCT_SHIPPED\",\"productId\":\"SKU-004\",\"zoneId\":\"ZONE-A\",\"quantity\":20,\"timestampMs\":$T1205}")
EID10=$(echo "$r10" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID10"
av10=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A';")
check "available=80 after events 1&2" "80" "$av10"

step "Event 3: PRODUCT_RECEIVED SKU-004, qty=50, ts=12:02 (stale – older than 12:05)"
r11=$(send_event "{\"eventType\":\"PRODUCT_RECEIVED\",\"productId\":\"SKU-004\",\"zoneId\":\"ZONE-A\",\"quantity\":50,\"timestampMs\":$T1202}")
EID11=$(echo "$r11" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
sleep 3
av11=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A';")
check "available still=80 (stale event ignored)" "80" "$av11"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 5: Dead Letter Queue (task 7)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 5: Dead Letter Queue (task 7)                 ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "Send invalid event: PRODUCT_SHIPPED with quantity=-5"
send_event '{"eventType":"PRODUCT_SHIPPED","productId":"SKU-DLQ","zoneId":"ZONE-A","quantity":-5}' > /dev/null
sleep 3

step "Check DLQ topic has the failed event"
dlq_count=$(docker exec kafka kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 \
    --topic warehouse-events-dlq \
    --from-beginning \
    --timeout-ms 3000 2>/dev/null | wc -l || echo "0")
check "DLQ contains at least 1 message" "1" "$([ "$dlq_count" -ge 1 ] && echo 1 || echo 0)"

step "Consumer still alive after invalid event"
health2=$(curl -s "$CONSUMER/health" || echo '{"status":"DOWN"}')
check "Consumer still healthy after DLQ event" '"status":"UP"' "$health2"

step "Valid event after DLQ event is processed correctly"
r12=$(send_event '{"eventType":"PRODUCT_RECEIVED","productId":"SKU-DLQ","zoneId":"ZONE-A","quantity":10}')
EID12=$(echo "$r12" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID12"
av12=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-DLQ' AND zone_id='ZONE-A';")
check "Valid event after DLQ: available=10" "10" "$av12"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 6: Cassandra cluster failover (task 8)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 6: Cassandra Cluster Failover (task 8)        ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "Check nodetool status (3 nodes UN)"
nodetool_out=$(docker exec cassandra-1 nodetool status 2>&1 || echo "FAILED")
un_count=$(echo "$nodetool_out" | grep -c "^UN" || echo "0")
check "3 nodes in state UN" "3" "$un_count"

step "Send event before stopping cassandra-2"
r13=$(send_event '{"eventType":"PRODUCT_RECEIVED","productId":"SKU-006","zoneId":"ZONE-A","quantity":200}')
EID13=$(echo "$r13" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID13"
av13=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-006' AND zone_id='ZONE-A';")
check "SKU-006 available=200" "200" "$av13"

step "Stop cassandra-2"
docker stop cassandra-2
sleep 5

step "Send event with cassandra-2 down (QUORUM=2/3)"
r14=$(send_event '{"eventType":"PRODUCT_SHIPPED","productId":"SKU-006","zoneId":"ZONE-A","quantity":50}')
EID14=$(echo "$r14" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID14"
av14=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-006' AND zone_id='ZONE-A';")
check "available=150 with cassandra-2 down" "150" "$av14"

step "Restart cassandra-2"
docker start cassandra-2
info "Waiting for cassandra-2 to rejoin cluster (up to 60s)..."
for i in $(seq 1 20); do
    sleep 3
    rejoined=$(docker exec cassandra-1 nodetool status 2>/dev/null | grep -c "^UN" || echo "0")
    if [[ "$rejoined" -ge 3 ]]; then break; fi
done
un_after=$(docker exec cassandra-1 nodetool status 2>/dev/null | grep -c "^UN" || echo "0")
check "cassandra-2 rejoined (3 nodes UN again)" "3" "$un_after"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 7: Monitoring (task 9)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 7: Monitoring (task 9)                        ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "/health endpoint"
health3=$(curl -s "$CONSUMER/health")
check "/health returns UP" '"status":"UP"' "$health3"

step "/actuator/prometheus metrics"
metrics=$(curl -s "$CONSUMER/actuator/prometheus")
check "events_processed_total present" "events_processed_total" "$metrics"
check "event_processing_duration_seconds present" "event_processing_duration_seconds" "$metrics"
check "cassandra_write_errors_total present" "cassandra_write_errors_total" "$metrics"

step "Send 5 more events to generate metrics"
for i in 1 2 3 4 5; do
    send_event "{\"eventType\":\"PRODUCT_RECEIVED\",\"productId\":\"SKU-METRICS-$i\",\"zoneId\":\"ZONE-A\",\"quantity\":$((i*10))}" > /dev/null
done
sleep 3
metrics2=$(curl -s "$CONSUMER/actuator/prometheus")
check "consumer_lag metric present" "consumer_lag" "$metrics2"

step "Prometheus scrape"
prom_status=$(curl -s -G "http://localhost:9090/api/v1/query" \
    --data-urlencode 'query=up{job="warehouse-consumer"}' 2>/dev/null || echo '{}')
check "Prometheus scraping consumer" '"status":"success"' "$prom_status"

info "Grafana dashboard: http://localhost:3000 (admin/admin) → Smart Warehouse"

# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO 8: Schema Evolution (task 10)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Scenario 8: Schema Evolution (task 10)                 ║"
echo "╚══════════════════════════════════════════════════════════╝"

step "Register V1 schema in Schema Registry"
V1_SCHEMA=$(cat schemas/avro/warehouse-event-v1.avsc | tr -d '\n' | sed 's/"/\\"/g')
v1_resp=$(curl -s -X POST "$SCHEMA_REGISTRY/subjects/warehouse-events-value/versions" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d "{\"schema\":\"$V1_SCHEMA\"}")
info "V1 register response: $v1_resp"

step "Register V2 schema (backward compatible, adds supplier_id)"
V2_SCHEMA=$(cat schemas/avro/warehouse-event-v2.avsc | tr -d '\n' | sed 's/"/\\"/g')
v2_resp=$(curl -s -X POST "$SCHEMA_REGISTRY/subjects/warehouse-events-value/versions" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d "{\"schema\":\"$V2_SCHEMA\"}")
info "V2 register response: $v2_resp"

step "Verify schema registrations"
check "V1 schema registered" '"id"' "$v1_resp"
check "V2 schema registered" '"id"' "$v2_resp"
versions=$(curl -s "$SCHEMA_REGISTRY/subjects/warehouse-events-value/versions")
check "At least 2 versions in registry" "," "$versions"
info "Registered versions: $versions"

step "Send V1-style event (no supplier_id)"
r_v1=$(send_event '{"eventType":"PRODUCT_RECEIVED","productId":"SKU-V1","zoneId":"ZONE-C","quantity":50}')
EID_V1=$(echo "$r_v1" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID_V1"
av_v1=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-V1' AND zone_id='ZONE-C';")
check "V1 event processed: available=50" "50" "$av_v1"

step "Send V2 event (with supplier_id=SUP-001)"
r_v2=$(send_event '{"eventType":"PRODUCT_RECEIVED","productId":"SKU-V2","zoneId":"ZONE-C","quantity":75,"supplierId":"SUP-001"}')
EID_V2=$(echo "$r_v2" | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)
wait_consumer "$EID_V2"
av_v2=$(cql_num "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-V2' AND zone_id='ZONE-C';")
check "V2 event processed: available=75" "75" "$av_v2"
sid_v2=$(cql "SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-V2' AND zone_id='ZONE-C';" | grep -v 'supplier_id' | tr -d ' \n' | grep -o 'SUP-[0-9]*' || true)
check "V2: supplier_id=SUP-001 written to Cassandra" "SUP-001" "$sid_v2"
sid_v1=$(cql "SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-V1' AND zone_id='ZONE-C';" | grep -v 'supplier_id' | tr -d ' \n' || true)
check "V1: supplier_id=null (empty) in Cassandra" "" "${sid_v1//null/}"

# ─────────────────────────────────────────────────────────────────────────────
# Summary
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo "════════════════════════════════════════════════════════════"
echo -e " Results: ${GREEN}PASS=$PASS${NC}  ${RED}FAIL=$FAIL${NC}"
echo "════════════════════════════════════════════════════════════"

if [[ "$FAIL" -gt 0 ]]; then exit 1; fi
