from datetime import datetime, timedelta
import os
import subprocess
import time

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Helper to get paths
PIPELINE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT_ROOT = os.path.dirname(PIPELINE_DIR)
VENV_PYTHON = os.path.join(PIPELINE_DIR, ".venv-de", "bin", "python")
E2E_ARTIFACT_FILE = os.path.join(PIPELINE_DIR, "data", "e2e_order_artifact.json")

default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0, # "Avoid excessive retries that waste RAM"
    'retry_delay': timedelta(minutes=1)
}

dag = DAG(
    'ecommerce_local_e2e',
    default_args=default_args,
    description='E2E Local MVP Pipeline for Real-time E-commerce Analytics',
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['mvp', 'local', 'e2e'],
    max_active_runs=1
)

def _resolve_api_config():
    """
    Resolves API port, host, and URL with deterministic precedence:
    1. E2E_API_PORT (repository standard override)
    2. API_PORT (secondary override)
    3. 8080 (default fallback)
    """
    port_str = os.environ.get("E2E_API_PORT") or os.environ.get("API_PORT") or "8080"
    try:
        port = int(port_str)
    except ValueError:
        port = 8080
    host = os.environ.get("API_HOST", "127.0.0.1")
    url = os.environ.get("API_URL", f"http://{host}:{port}")
    return port, host, url

def _check_infrastructure():
    print("TASK START: Checking infrastructure")
    import socket

    pg_port = int(os.environ.get("POSTGRES_PORT", "15432"))
    kafka_port = int(os.environ.get("KAFKA_PORT", "9092"))
    api_port, api_host, api_url = _resolve_api_config()

    # Check Postgres
    print(f"Checking PostgreSQL on localhost:{pg_port}...")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(2.0)
        if s.connect_ex(('127.0.0.1', pg_port)) != 0:
            raise RuntimeError(f"PostgreSQL is not reachable on localhost:{pg_port}")

    # Check Kafka
    print(f"Checking Kafka on localhost:{kafka_port}...")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(2.0)
        if s.connect_ex(('127.0.0.1', kafka_port)) != 0:
            raise RuntimeError(f"Kafka is not reachable on localhost:{kafka_port}")

    # Check Spring Boot API
    print(f"Checking Spring Boot API on {api_host}:{api_port} ({api_url})...")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(2.0)
        if s.connect_ex((api_host, api_port)) != 0:
            raise RuntimeError(f"Spring Boot API is not reachable on {api_host}:{api_port}. Please start the backend.")

    # Check Spark/Python
    if not os.path.exists(VENV_PYTHON):
        raise RuntimeError(f"Python not found at {VENV_PYTHON}")

    print("TASK END: Infrastructure reachable")

def _await_outbox_sync():
    print("TASK START: Awaiting Outbox and Kafka Synchronization")
    import json
    import time
    import psycopg2
    from confluent_kafka import Consumer, TopicPartition

    if not os.path.exists(E2E_ARTIFACT_FILE):
        raise RuntimeError(f"E2E order artifact not found at {E2E_ARTIFACT_FILE}. Simulation task may have failed.")

    with open(E2E_ARTIFACT_FILE, "r", encoding="utf-8") as f:
        artifact = json.load(f)

    order_id = artifact.get("order_id")
    if not order_id:
        raise RuntimeError(f"E2E artifact at {E2E_ARTIFACT_FILE} does not contain 'order_id'.")

    print(f"Correlating Outbox events for Target Order ID: {order_id}")

    db_host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
    db_port = int(os.environ.get("POSTGRES_PORT", "15432"))
    db_user = os.environ.get("POSTGRES_USER", "ecommerce")
    db_pass = os.environ.get("POSTGRES_PASSWORD", "ecommerce_password")
    db_name = os.environ.get("POSTGRES_DB", "ecommerce_db")
    timeout = int(os.environ.get("OUTBOX_TIMEOUT_SECONDS", "30"))
    kafka_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic = os.environ.get("KAFKA_TOPIC", "ecommerce.events")

    start_time = time.time()
    published = False

    while time.time() - start_time < timeout:
        conn = None
        cur = None
        try:
            conn = psycopg2.connect(
                host=db_host, port=db_port, user=db_user, password=db_pass, dbname=db_name, connect_timeout=3
            )
            cur = conn.cursor()
            cur.execute("""
                SELECT id, aggregate_type, aggregate_id, event_type, status, last_error, published_at
                FROM outbox_events
                WHERE aggregate_id = %s
                ORDER BY created_at ASC
            """, (order_id,))
            rows = cur.fetchall()

            cur.execute("SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'")
            pending_count = cur.fetchone()[0]

            if rows:
                failed_events = [r for r in rows if r[4] == 'FAILED']
                if failed_events:
                    raise RuntimeError(f"Outbox events failed for order {order_id}: {failed_events}")

                published_events = [r for r in rows if r[4] == 'PUBLISHED']
                event_types = [r[3] for r in published_events]

                # Both ORDER_CREATED and ORDER_PAID must be published and no pending events
                if 'ORDER_CREATED' in event_types and 'ORDER_PAID' in event_types and pending_count == 0:
                    print(f"Confirmed outbox publication for order {order_id}:")
                    for pe in published_events:
                        print(f"  * Event: {pe[3]} | Status: {pe[4]} | Published At: {pe[6]}")
                    published = True
                    break
        except Exception as e:
            if isinstance(e, RuntimeError):
                raise
            print(f"Transient polling check: {e}")
        finally:
            if cur is not None:
                cur.close()
            if conn is not None:
                conn.close()

        time.sleep(1.0)

    if not published:
        raise TimeoutError(f"Outbox polling timed out after {timeout}s for order {order_id}!")

    # Verify Kafka broker topic is accessible and has progressing watermarks
    c = None
    try:
        c = Consumer({
            'bootstrap.servers': kafka_servers,
            'group.id': f'airflow-probe-{time.time_ns()}',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        })
        meta = c.list_topics(topic=kafka_topic, timeout=5)
        if kafka_topic not in meta.topics:
            raise RuntimeError(f"Kafka topic {kafka_topic} not found on broker {kafka_servers}!")
        parts = meta.topics[kafka_topic].partitions
        total_watermark = 0
        for p_id in parts:
            tp = TopicPartition(kafka_topic, p_id)
            low, high = c.get_watermark_offsets(tp, timeout=5)
            total_watermark += high
        print(f"Kafka Broker ACK confirmed: Topic '{kafka_topic}' watermark total: {total_watermark} messages.")
    finally:
        if c is not None:
            c.close()

    print("TASK END: Outbox and Kafka synchronization confirmed.")

def _resource_profiling():
    print("TASK START: Resource Profiling")
    data_dir = os.path.join(PIPELINE_DIR, "data")
    if os.path.exists(data_dir):
        total_size = 0
        for dirpath, _, filenames in os.walk(data_dir):
            for f in filenames:
                fp = os.path.join(dirpath, f)
                if not os.path.islink(fp):
                    total_size += os.path.getsize(fp)
        print(f"Total data directory size: {total_size / (1024 * 1024):.2f} MB")
    print("TASK END")

t_check_infra = PythonOperator(
    task_id='check_infrastructure',
    python_callable=_check_infrastructure,
    dag=dag
)

# In produce_events, dynamically resolve API_URL from environment at runtime
_, _, default_api_url = _resolve_api_config()
t_produce_events = BashOperator(
    task_id='produce_events',
    bash_command=(
        f'cd "{PROJECT_ROOT}" && '
        f'export PYTHONPATH="{PROJECT_ROOT}/data-pipeline" && '
        f'export API_URL="${{API_URL:-{default_api_url}}}" && '
        f'export E2E_ARTIFACT_FILE="{E2E_ARTIFACT_FILE}" && '
        f'"{VENV_PYTHON}" test/e2e/simulate_app_traffic.py'
    ),
    dag=dag
)

t_await_outbox_sync = PythonOperator(
    task_id='await_outbox_sync',
    python_callable=_await_outbox_sync,
    dag=dag
)

t_bronze_ingestion = BashOperator(
    task_id='bronze_ingestion',
    bash_command=f'cd "{PROJECT_ROOT}" && export PYTHONPATH="{PROJECT_ROOT}/data-pipeline" && "{VENV_PYTHON}" -m bronze.run_batch',
    execution_timeout=timedelta(minutes=5),
    dag=dag
)

t_silver_transformation = BashOperator(
    task_id='silver_transformation',
    bash_command=f'cd "{PROJECT_ROOT}" && export PYTHONPATH="{PROJECT_ROOT}/data-pipeline" && export PYSPARK_PYTHON="{VENV_PYTHON}" && export PYSPARK_DRIVER_PYTHON="{VENV_PYTHON}" && "{VENV_PYTHON}" -m silver.main',
    execution_timeout=timedelta(minutes=10),
    dag=dag
)

t_gold_transformation = BashOperator(
    task_id='gold_transformation',
    bash_command=f'cd "{PROJECT_ROOT}" && export PYTHONPATH="{PROJECT_ROOT}/data-pipeline" && export PYSPARK_PYTHON="{VENV_PYTHON}" && export PYSPARK_DRIVER_PYTHON="{VENV_PYTHON}" && "{VENV_PYTHON}" -m gold.main',
    execution_timeout=timedelta(minutes=10),
    dag=dag
)

t_duckdb_validation = BashOperator(
    task_id='duckdb_validation',
    bash_command=f'cd "{PROJECT_ROOT}" && export PYTHONPATH="{PROJECT_ROOT}/data-pipeline" && "{VENV_PYTHON}" data-pipeline/validate_analytics.py',
    dag=dag
)

t_resource_profiling = PythonOperator(
    task_id='resource_profiling',
    python_callable=_resource_profiling,
    dag=dag
)

# Set dependencies
t_check_infra >> t_produce_events >> t_await_outbox_sync >> t_bronze_ingestion >> t_silver_transformation >> t_gold_transformation >> t_duckdb_validation >> t_resource_profiling
