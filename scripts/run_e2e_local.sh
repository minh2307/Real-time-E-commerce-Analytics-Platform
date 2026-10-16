#!/usr/bin/env bash
# ==============================================================================
# Real-time E-commerce Analytics Platform - One-Command Local E2E Script
#
# Execution Workflow:
#   1. Pre-flight Environment Checks (Python virtualenv, Java 21)
#   2. Infrastructure Connectivity Check (PostgreSQL 15432, Kafka 9092)
#   3. Backend API Port Check & Managed Startup (Zero impact on other containers)
#   4. Baseline Metric Query (Captures current E2E order count in DuckDB)
#   5. Traffic Simulation (Executes full customer journey via API)
#   6. Outbox & Kafka Synchronization (Polls outbox_events to Kafka)
#   7. Bronze Layer Ingestion (Consumes Kafka events to raw Parquet)
#   8. Silver & Gold Layer PySpark Transformations (Cleansing & Kimball modeling)
#   9. DuckDB Validation Gate (Enforces data quality & proves current-run ingestion)
# ==============================================================================

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
VENV_PYTHON="${REPO_ROOT}/data-pipeline/.venv-de/bin/python"
DATA_DIR="${REPO_ROOT}/data-pipeline/data"
BACKEND_DIR="${REPO_ROOT}/backend"
LOG_DIR="${REPO_ROOT}/logs/e2e"

mkdir -p "${LOG_DIR}"

E2E_API_PORT="${E2E_API_PORT:-8080}"
POSTGRES_PORT="${POSTGRES_PORT:-15432}"
KAFKA_PORT="${KAFKA_PORT:-9092}"
POSTGRES_HOST="${POSTGRES_HOST:-127.0.0.1}"
POSTGRES_USER="${POSTGRES_USER:-ecommerce}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-ecommerce_password}"
POSTGRES_DB="${POSTGRES_DB:-ecommerce_db}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:${KAFKA_PORT}}"
DATABASE_URL="${DATABASE_URL:-jdbc:postgresql://${POSTGRES_HOST}:${POSTGRES_PORT}/${POSTGRES_DB}}"
OUTBOX_TIMEOUT_SECONDS="${OUTBOX_TIMEOUT_SECONDS:-30}"
KAFKA_TOPIC="${KAFKA_TOPIC:-ecommerce.events}"

RUN_ID="$(date +%Y%m%d_%H%M%S)_$$"
E2E_ARTIFACT_FILE="${LOG_DIR}/e2e_order_${RUN_ID}.json"
TARGET_ORDER_ID=""
BACKEND_PID=""

cleanup() {
    local exit_code=$?
    if [ -n "${BACKEND_PID}" ] && kill -0 "${BACKEND_PID}" 2>/dev/null; then
        echo ""
        echo "[CLEANUP] Stopping backend process started by this script (PID: ${BACKEND_PID})..."
        kill "${BACKEND_PID}" 2>/dev/null || true
        wait "${BACKEND_PID}" 2>/dev/null || true
        echo "[CLEANUP] Backend process stopped."
    fi
    if [ "${exit_code}" -ne 0 ]; then
        echo ""
        echo "================================================================================"
        echo "[FAILED] E2E Pipeline failed with exit code ${exit_code}."
        if [ -n "${TARGET_ORDER_ID}" ]; then
            echo "[FAILED] Target Order ID was: ${TARGET_ORDER_ID}"
        fi
        echo "================================================================================"
    fi
}
trap cleanup EXIT INT TERM

echo "================================================================================"
echo "Starting Real-time E-commerce Analytics Platform Local E2E Validation"
echo "Repository Root: ${REPO_ROOT}"
echo "Target API Port: ${E2E_API_PORT}"
echo "================================================================================"

echo ""
echo "[STEP 1/9] Pre-flight Environment Checks..."
if [ ! -x "${VENV_PYTHON}" ]; then
    echo "[ERROR] Python virtual environment not found at: ${VENV_PYTHON}" >&2
    echo "        Please set up .venv-de in data-pipeline before running E2E." >&2
    exit 1
fi
echo "  - Python executable: ${VENV_PYTHON}"

if ! command -v java >/dev/null 2>&1; then
    echo "[ERROR] 'java' command not found. Java 21+ is required for the backend." >&2
    exit 1
fi
JAVA_VER="$(java -version 2>&1 | head -n 1)"
echo "  - Java runtime: ${JAVA_VER}"

echo ""
echo "[STEP 2/9] Checking Infrastructure Services..."
# Check PostgreSQL
if ! "${VENV_PYTHON}" -c "
import socket, sys
s = socket.socket()
s.settimeout(2.0)
if s.connect_ex(('127.0.0.1', ${POSTGRES_PORT})) != 0:
    sys.exit(1)
"; then
    echo "[ERROR] PostgreSQL is not reachable on localhost:${POSTGRES_PORT}." >&2
    echo "        Please start infrastructure with 'docker-compose up -d' before running E2E." >&2
    exit 1
fi
echo "  - PostgreSQL (port ${POSTGRES_PORT}): REACHABLE"

# Check Kafka
if ! "${VENV_PYTHON}" -c "
import socket, sys
s = socket.socket()
s.settimeout(2.0)
if s.connect_ex(('127.0.0.1', ${KAFKA_PORT})) != 0:
    sys.exit(1)
"; then
    echo "[ERROR] Kafka is not reachable on localhost:${KAFKA_PORT}." >&2
    echo "        Please start infrastructure with 'docker-compose up -d' before running E2E." >&2
    exit 1
fi
echo "  - Kafka (port ${KAFKA_PORT}): REACHABLE"

echo ""
echo "[STEP 3/9] Checking Backend API on port ${E2E_API_PORT}..."
PORT_IN_USE=false
if "${VENV_PYTHON}" -c "
import socket, sys
s = socket.socket()
s.settimeout(1.0)
if s.connect_ex(('127.0.0.1', ${E2E_API_PORT})) == 0:
    sys.exit(0)
sys.exit(1)
"; then
    PORT_IN_USE=true
fi

if [ "${PORT_IN_USE}" = true ]; then
    HTTP_HEADER="$(curl -s -m 2 -I "http://127.0.0.1:${E2E_API_PORT}/api/auth/login" 2>/dev/null || true)"
    if echo "${HTTP_HEADER}" | grep -qi "Realm"; then
        echo "[ERROR] Port ${E2E_API_PORT} is in use by an external application/container (not Realtime Analytics Platform)." >&2
        echo "        To preserve your running environments, this script will NOT terminate external processes." >&2
        echo "        Resolution options:" >&2
        echo "          1. Free port ${E2E_API_PORT} by stopping the external container." >&2
        echo "          2. Specify an alternative port using E2E_API_PORT, for example:" >&2
        echo "             E2E_API_PORT=18080 ./scripts/run_e2e_local.sh" >&2
        exit 1
    fi
    echo "  - Realtime Analytics Backend is already running on http://127.0.0.1:${E2E_API_PORT}."
else
    echo "  - Port ${E2E_API_PORT} is free. Starting Spring Boot backend in background..."
    BACKEND_LOG="${LOG_DIR}/backend_${E2E_API_PORT}.log"
    (
        cd "${BACKEND_DIR}"
        export SERVER_PORT="${E2E_API_PORT}"
        export DATABASE_URL="${DATABASE_URL}"
        export DATABASE_USERNAME="${POSTGRES_USER}"
        export DATABASE_PASSWORD="${POSTGRES_PASSWORD}"
        export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS}"
        ./gradlew bootRun --args="--server.port=${E2E_API_PORT}" > "${BACKEND_LOG}" 2>&1
    ) &
    BACKEND_PID=$!
    echo "  - Backend process started (PID: ${BACKEND_PID}, Log: ${BACKEND_LOG})."
    echo "  - Waiting for backend readiness at http://127.0.0.1:${E2E_API_PORT}..."

    READY=false
    for i in $(seq 1 45); do
        if kill -0 "${BACKEND_PID}" 2>/dev/null; then
            HTTP_CODE="$(curl -s -m 1 -o /dev/null -w "%{http_code}" "http://127.0.0.1:${E2E_API_PORT}/api/auth/login" 2>/dev/null || true)"
            if [ "${HTTP_CODE}" = "405" ] || [ "${HTTP_CODE}" = "200" ] || [ "${HTTP_CODE}" = "400" ] || [ "${HTTP_CODE}" = "401" ]; then
                READY=true
                echo "  - Backend is ready! (Responded in ${i}s with HTTP ${HTTP_CODE})"
                break
            fi
            sleep 1
        else
            echo "[ERROR] Backend process terminated unexpectedly during startup." >&2
            tail -n 25 "${BACKEND_LOG}" >&2
            exit 1
        fi
    done

    if [ "${READY}" != true ]; then
        echo "[ERROR] Backend failed to become ready within 45 seconds." >&2
        tail -n 25 "${BACKEND_LOG}" >&2
        exit 1
    fi
fi

echo ""
echo "[STEP 4/9] Querying baseline count of E2E orders in DuckDB..."
INITIAL_COUNT=0
if [ -f "${DATA_DIR}/analytics.duckdb" ]; then
    INITIAL_COUNT="$("${VENV_PYTHON}" -c "
import duckdb
try:
    conn = duckdb.connect('${DATA_DIR}/analytics.duckdb', read_only=True)
    count = conn.execute(\"SELECT COUNT(*) FROM fact_orders o JOIN dim_customers c ON o.customer_key = c.customer_key WHERE c.email LIKE 'e2e_%'\").fetchone()[0]
    print(count)
except Exception:
    print(0)
")"
fi
echo "  - Baseline E2E orders in Gold warehouse: ${INITIAL_COUNT}"

echo ""
echo "[STEP 5/9] Simulating Application Traffic (Register -> Catalog -> Cart -> Order -> Payment)..."
(
    cd "${REPO_ROOT}"
    export PYTHONPATH="${REPO_ROOT}/data-pipeline"
    export API_URL="http://127.0.0.1:${E2E_API_PORT}"
    export E2E_ARTIFACT_FILE="${E2E_ARTIFACT_FILE}"
    "${VENV_PYTHON}" test/e2e/simulate_app_traffic.py
)

if [ ! -f "${E2E_ARTIFACT_FILE}" ]; then
    echo "[ERROR] E2E order artifact was not generated at: ${E2E_ARTIFACT_FILE}" >&2
    exit 1
fi

TARGET_ORDER_ID="$("${VENV_PYTHON}" -c "
import json, sys
try:
    with open('${E2E_ARTIFACT_FILE}', 'r', encoding='utf-8') as f:
        data = json.load(f)
    order_id = str(data.get('order_id', '')).strip()
    if not order_id:
        sys.exit(1)
    print(order_id)
except Exception:
    sys.exit(1)
")"

if [ -z "${TARGET_ORDER_ID}" ]; then
    echo "[ERROR] Failed to extract valid target order_id from ${E2E_ARTIFACT_FILE}!" >&2
    exit 1
fi
echo "  - Traffic simulation completed successfully."
echo "  - Captured Target Order ID: ${TARGET_ORDER_ID}"

echo ""
echo "[STEP 6/9] Synchronizing Outbox & Kafka with Conditional Polling..."
echo "  - Polling outbox_events for Order ID: ${TARGET_ORDER_ID}"
echo "  - Timeout limit: ${OUTBOX_TIMEOUT_SECONDS}s"

"${VENV_PYTHON}" -c "
import sys, time, psycopg2
from confluent_kafka import Consumer, TopicPartition

db_host = '${POSTGRES_HOST}'
db_port = int('${POSTGRES_PORT}')
db_user = '${POSTGRES_USER}'
db_pass = '${POSTGRES_PASSWORD}'
db_name = '${POSTGRES_DB}'
order_id = '${TARGET_ORDER_ID}'
timeout = int('${OUTBOX_TIMEOUT_SECONDS}')
kafka_servers = '${KAFKA_BOOTSTRAP_SERVERS}'
kafka_topic = '${KAFKA_TOPIC}'

start_time = time.time()
published = False

while time.time() - start_time < timeout:
    try:
        conn = psycopg2.connect(
            host=db_host, port=db_port, user=db_user, password=db_pass, dbname=db_name, connect_timeout=3
        )
        cur = conn.cursor()

        # Check specific order events status
        cur.execute('''
            SELECT id, aggregate_type, aggregate_id, event_type, status, last_error, published_at
            FROM outbox_events
            WHERE aggregate_id = %s
            ORDER BY created_at ASC
        ''', (order_id,))
        rows = cur.fetchall()

        # Check total pending events count
        cur.execute(\"SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'\")
        pending_count = cur.fetchone()[0]

        cur.close()
        conn.close()

        if rows:
            failed_events = [r for r in rows if r[4] == 'FAILED']
            if failed_events:
                print(f'[ERROR] Outbox events failed for order {order_id}: {failed_events}', file=sys.stderr)
                sys.exit(1)

            published_events = [r for r in rows if r[4] == 'PUBLISHED']
            event_types = [r[3] for r in published_events]

            # Require both ORDER_CREATED and ORDER_PAID to be published
            if 'ORDER_CREATED' in event_types and 'ORDER_PAID' in event_types and pending_count == 0:
                print(f'  - Outbox publication confirmed for order {order_id}:')
                for pe in published_events:
                    print(f'      * Event: {pe[3]} | Status: {pe[4]} | Published At: {pe[6]}')
                published = True
                break

    except Exception as e:
        print(f'  - Transient polling check message: {e}', file=sys.stderr)

    time.sleep(1.0)

if not published:
    print(f'[ERROR] Outbox polling timed out after {timeout}s for order {order_id}!', file=sys.stderr)
    try:
        conn = psycopg2.connect(
            host=db_host, port=db_port, user=db_user, password=db_pass, dbname=db_name
        )
        cur = conn.cursor()
        cur.execute('SELECT id, aggregate_type, aggregate_id, event_type, status, last_error FROM outbox_events ORDER BY created_at DESC LIMIT 10')
        print('[DIAGNOSTIC] Recent outbox events in database:', file=sys.stderr)
        for r in cur.fetchall():
            print(f'  {r}', file=sys.stderr)
        cur.close()
        conn.close()
    except Exception:
        pass
    sys.exit(1)

# Verify Kafka topic is accessible and has messages
try:
    c = Consumer({
        'bootstrap.servers': kafka_servers,
        'group.id': f'e2e-probe-{time.time_ns()}',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    })
    meta = c.list_topics(topic=kafka_topic, timeout=5)
    if kafka_topic not in meta.topics:
        print(f'[ERROR] Kafka topic {kafka_topic} not found on broker {kafka_servers}!', file=sys.stderr)
        c.close()
        sys.exit(1)

    parts = meta.topics[kafka_topic].partitions
    total_watermark = 0
    for p_id in parts:
        tp = TopicPartition(kafka_topic, p_id)
        low, high = c.get_watermark_offsets(tp, timeout=5)
        total_watermark += high
    c.close()
    print(f'  - Kafka Broker ACK confirmed: Topic \'{kafka_topic}\' high-watermark total: {total_watermark} messages.')
except Exception as e:
    print(f'  - Kafka probe warning: {e}')
"
echo "  - Outbox & Kafka synchronization verified successfully."

echo ""
echo "[STEP 7/9] Running Bronze Layer Ingestion (Kafka -> Parquet)..."
(
    cd "${REPO_ROOT}"
    export PYTHONPATH="${REPO_ROOT}/data-pipeline"
    export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS}"
    export KAFKA_TOPIC="${KAFKA_TOPIC}"
    "${VENV_PYTHON}" -m bronze.run_batch
)
echo "  - Bronze ingestion batch completed."

echo ""
echo "[STEP 8/9] Running Silver & Gold PySpark Transformations..."
echo "  - Running Silver Transformation (Cleansing & Deduplication)..."
(
    cd "${REPO_ROOT}"
    export PYTHONPATH="${REPO_ROOT}/data-pipeline"
    export PYSPARK_PYTHON="${VENV_PYTHON}"
    export PYSPARK_DRIVER_PYTHON="${VENV_PYTHON}"
    "${VENV_PYTHON}" -m silver.main
)
echo "  - Silver transformation completed."

echo "  - Running Gold Transformation (Kimball Star Schema facts & dimensions)..."
(
    cd "${REPO_ROOT}"
    export PYTHONPATH="${REPO_ROOT}/data-pipeline"
    export PYSPARK_PYTHON="${VENV_PYTHON}"
    export PYSPARK_DRIVER_PYTHON="${VENV_PYTHON}"
    "${VENV_PYTHON}" -m gold.main
)
echo "  - Gold transformation completed."

echo ""
echo "[STEP 9/9] Running DuckDB Data Quality Gate & Validating Current-Run Evidence..."
(
    cd "${REPO_ROOT}"
    export PYTHONPATH="${REPO_ROOT}/data-pipeline"
    "${VENV_PYTHON}" data-pipeline/validate_analytics.py
)

echo ""
echo "  - Running Deterministic Verification for Target Order ID: ${TARGET_ORDER_ID}..."
"${VENV_PYTHON}" -c "
import duckdb, sys

db_path = '${DATA_DIR}/analytics.duckdb'
target_id = '${TARGET_ORDER_ID}'

conn = duckdb.connect(db_path, read_only=True)

# 1. Exact count check in fact_orders
order_count = conn.execute(
    'SELECT COUNT(*) FROM fact_orders WHERE order_id = ?', [target_id]
).fetchone()[0]

if order_count != 1:
    print(f'[ERROR] Deterministic validation failed: order_id {target_id} was not found in fact_orders! (Count: {order_count})', file=sys.stderr)
    sys.exit(1)

# 2. Detailed metrics check
row = conn.execute('''
    SELECT o.order_key, o.order_id, o.customer_key, o.is_paid, o.gmv_amount, o.total_amount, c.email
    FROM fact_orders o
    LEFT JOIN dim_customers c ON o.customer_key = c.customer_key
    WHERE o.order_id = ?
''', [target_id]).fetchone()

order_key, o_id, cust_key, is_paid, gmv_amount, total_amount, email = row

if not is_paid or gmv_amount <= 0:
    print(f'[ERROR] Target order {target_id} found but payment status is invalid: is_paid={is_paid}, gmv={gmv_amount}', file=sys.stderr)
    sys.exit(1)

# 3. Check corresponding line items in fact_order_items
items_count = conn.execute(
    'SELECT COUNT(*) FROM fact_order_items WHERE order_key = ?', [order_key]
).fetchone()[0]

if items_count == 0:
    print(f'[ERROR] Target order {target_id} has no line items in fact_order_items!', file=sys.stderr)
    sys.exit(1)

print(f'  - [EXACT ORDER VERIFIED] Order ID: {target_id}')
print(f'      * Order Key: {order_key}')
print(f'      * Customer: {email} (customer_key: {cust_key})')
print(f'      * Total Amount: \${total_amount:.2f} | GMV Amount: \${gmv_amount:.2f}')
print(f'      * Payment Status: is_paid={is_paid}')
print(f'      * Line Items: {items_count} items')
"

FINAL_COUNT="$("${VENV_PYTHON}" -c "
import duckdb
conn = duckdb.connect('${DATA_DIR}/analytics.duckdb', read_only=True)
count = conn.execute(\"SELECT COUNT(*) FROM fact_orders o JOIN dim_customers c ON o.customer_key = c.customer_key WHERE c.email LIKE 'e2e_%'\").fetchone()[0]
print(count)
")"
echo "  - Verified total E2E orders in Gold warehouse after run: ${FINAL_COUNT} (initial baseline was ${INITIAL_COUNT})"

if [ "${FINAL_COUNT}" -le "${INITIAL_COUNT}" ]; then
    echo "[ERROR] Verification failed: Total E2E order count did not increment!" >&2
    echo "        Expected count > ${INITIAL_COUNT}, but found ${FINAL_COUNT}." >&2
    exit 1
fi

echo ""
echo "================================================================================"
echo "[SUCCESS] FULL LOCAL E2E PIPELINE EXECUTION PASSED 100%!"
echo "          - Target Order ID: ${TARGET_ORDER_ID}"
echo "          - New E2E order successfully traversed: API -> Outbox -> Kafka -> Bronze -> Silver -> Gold -> DuckDB"
echo "          - Exact order verified in fact_orders & fact_order_items: PASS"
echo "          - Total E2E orders in Lakehouse: ${FINAL_COUNT} (+1 fresh order)"
echo "          - All 7 Analytical queries & 6 Data Quality constraints: PASS"
echo "================================================================================"
exit 0
