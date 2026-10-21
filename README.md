# Real-time E-commerce Analytics Platform

This repository contains a full-stack, end-to-end Real-time E-commerce Analytics Platform. It is designed with a microservices-based backend, an event-driven architecture using Kafka, and a modern data pipeline built with Apache Spark and DuckDB. 

## 🏗 Architecture

The platform is divided into two major components:

### 1. Backend Systems (Spring Boot)
- **Domain-Driven Design (DDD):** Divided into `user`, `catalog`, `inventory`, `cart`, `order`, and `payment` modules.
- **Outbox Pattern:** Ensures reliable event delivery. Domain events (e.g., `ORDER_CREATED`, `PAYMENT_COMPLETED`) are safely stored in Postgres alongside business transactions.
- **Microservices-ready:** Managed boundaries enforced via **ArchUnit** tests, preventing tight coupling between domains.
- **Kafka Connect / Poller:** Outbox events are pushed to Kafka (`ecommerce.events` topic).

### 2. Data Pipeline (Apache Spark & DuckDB)
- **Bronze Layer (Ingestion):** Spark Streaming consumer reads raw JSON from Kafka and writes raw Parquet files to the Bronze data lake.
- **Silver Layer (Cleansing):** Deduplicates events, extracts fields, and validates schemas. Drops malformed records to a quarantine zone.
- **Gold Layer (Data Warehouse):** Dimensional modeling (Star Schema). 
  - **Dimensions:** `dim_customers`, `dim_products`, `dim_categories`
  - **Facts:** `fact_orders`, `fact_order_items`, `fact_payments`, `fact_product_views`
- **Analytics & Validation:** DuckDB is used to run high-performance SQL analytics directly on the Gold Parquet files. An automated data quality gate ensures no GMV duplication or fact multiplication.

### 3. Orchestration & Automation
- **One-Command Local E2E Orchestrator:** [`scripts/run_e2e_local.sh`](scripts/run_e2e_local.sh) automates the entire local verification lifecycle (infrastructure check, backend startup & readiness polling, traffic simulation, conditional Outbox/Kafka synchronization, Bronze batch ingestion, Silver/Gold PySpark transformations, DuckDB deterministic validation, and automatic process cleanup).
- **Airflow DAG:** [`data-pipeline/dags/ecommerce_local_e2e.py`](data-pipeline/dags/ecommerce_local_e2e.py) defines a 7-step dependency pipeline (`check_infrastructure` $\rightarrow$ `produce_events` $\rightarrow$ `bronze_ingestion` $\rightarrow$ `silver_transformation` $\rightarrow$ `gold_transformation` $\rightarrow$ `duckdb_validation` $\rightarrow$ `resource_profiling`).
- **CI/CD Automation:** GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) automatically runs backend integration tests (with PostgreSQL service container) and the Data Pipeline test suite on push and pull requests to `main` and `master`.

## 🚀 Tech Stack

- **Backend:** Java 21, Spring Boot 3.3.4, PostgreSQL 16, Gradle
- **Streaming:** Apache Kafka, confluent-kafka
- **Data Engineering:** Apache Spark (PySpark) 3.5.0, DuckDB, PyArrow, Pandas
- **Orchestration & CI/CD:** Apache Airflow 2.9.2, Bash, GitHub Actions
- **Testing:** Pytest, JUnit 5, ArchUnit, Testcontainers

## ⚙️ How to Run Locally

### Prerequisites
- Docker & Docker Compose
- Java 21+
- Python 3.12+ (with virtual environment in `data-pipeline/.venv-de`)

### 1. Start Infrastructure
Start PostgreSQL (port 15432) and Kafka (port 9092) using Docker Compose profiles:
```bash
docker compose -f infra/docker-compose.yml --profile backend --profile events up -d
```

### 2. Run Full Local E2E Pipeline (Recommended One-Command)
Execute the complete local pipeline with a single command:
```bash
./scripts/run_e2e_local.sh
```

If port 8080 is in use by an external application/container, specify an alternative port:
```bash
E2E_API_PORT=18080 ./scripts/run_e2e_local.sh
```

#### What `run_e2e_local.sh` does automatically:
1. **Pre-flight Checks:** Verifies Python `.venv-de` and Java 21+ runtime.
2. **Infrastructure Checks:** Confirms PostgreSQL (port 15432) and Kafka (port 9092) sockets are reachable.
3. **Backend Management:** Checks API port (default 8080 or `E2E_API_PORT`). If port is occupied by a foreign container, safely halts without terminating external processes. If free, starts Spring Boot in the background and polls readiness (`/api/auth/login`) up to 45 seconds.
4. **Baseline Order Query:** Records baseline count of E2E orders in DuckDB.
5. **Traffic Simulation:** Executes full customer journey via `test/e2e/simulate_app_traffic.py` (registers user, creates category/product, restocks inventory, adds to cart, creates order, completes payment), exports order metadata to a JSON artifact, and captures `TARGET_ORDER_ID`.
6. **Outbox & Kafka Synchronization:** Polls PostgreSQL `outbox_events` until both `ORDER_CREATED` and `ORDER_PAID` for `TARGET_ORDER_ID` are marked `PUBLISHED` (with 30s timeout) and probes the Kafka broker to verify topic availability and high-watermark progression (confirming broker publication prior to ingestion).
7. **Bronze Batch Ingestion:** Consumes Kafka events to raw Parquet files via `bronze.run_batch`.
8. **Silver & Gold Transformations:** Runs PySpark jobs for cleansing, schema enforcement, deduplication, and Kimball star schema fact/dimension modeling.
9. **DuckDB Validation Gate:** Executes 7 analytical queries, 6 data quality constraints, and a deterministic parameter-bound verification (`SELECT COUNT(*) FROM fact_orders WHERE order_id = ?`) confirming that the newly created order, its payment status (`is_paid = true`), and line items are correctly materialized in the Gold fact tables.
10. **Process Cleanup:** Trap ensures only the backend process started by the script is terminated on exit (`EXIT INT TERM`), leaving external containers untouched.

---

### Alternative: Step-by-Step Manual Execution

If you prefer to run each component manually:

> **Note:** All commands below assume execution from the **repository root directory** (`Real-time E-commerce Analytics Platform`).

#### 1. Start Backend API
In a separate terminal (or in the background):
```bash
(cd backend && ./gradlew bootRun)
```
*API runs on `http://localhost:8080` (or configured `SERVER_PORT`). Connects to PostgreSQL on port 15432 and Kafka on port 9092 by default.*

#### 2. Generate App Traffic
From the repository root:
```bash
export PYTHONPATH=$(pwd)/data-pipeline
./data-pipeline/.venv-de/bin/python test/e2e/simulate_app_traffic.py
```
*(If the backend is running on an alternative port such as 18080, run: `API_URL=http://localhost:18080 ./data-pipeline/.venv-de/bin/python test/e2e/simulate_app_traffic.py` — adjust the port number in `http://localhost:18080` if configured differently.)*

#### 3. Run Data Pipeline (Medallion Architecture)
From the repository root:
```bash
export DATA_DIR=$(pwd)/data-pipeline/data
export PYTHONPATH=$(pwd)/data-pipeline

# Bronze Ingestion (Batch mode)
./data-pipeline/.venv-de/bin/python -m bronze.run_batch

# Silver Cleansing & Deduplication
./data-pipeline/.venv-de/bin/python -m silver.main

# Gold Dimensional Modeling
./data-pipeline/.venv-de/bin/python -m gold.main
```

#### 4. Validate Analytics Data Quality
From the repository root:
```bash
./data-pipeline/.venv-de/bin/python data-pipeline/validate_analytics.py
```

## 🧪 Testing

The repository includes automated tests across backend, data pipeline, and orchestration tiers:

```bash
# 1. Backend Unit & Integration Tests (JUnit 5, ArchUnit)
(cd backend && ./gradlew test)

# 2. Data Pipeline Test Suite (37 tests across Bronze, Silver, Gold, Analytics)
(cd data-pipeline && ./.venv-de/bin/pytest tests/)
# Alternatively from repository root:
# ./data-pipeline/.venv-de/bin/pytest data-pipeline/tests/ -c data-pipeline/pytest.ini

# 3. Airflow DAG & CLI Validation (from repository root)
AIRFLOW_HOME=$(pwd)/data-pipeline/airflow_home ./data-pipeline/.venv-de/bin/airflow dags list
AIRFLOW_HOME=$(pwd)/data-pipeline/airflow_home ./data-pipeline/.venv-de/bin/airflow dags list-import-errors
AIRFLOW_HOME=$(pwd)/data-pipeline/airflow_home ./data-pipeline/.venv-de/bin/airflow tasks list ecommerce_local_e2e

# 4. Full Local E2E Execution (from repository root)
./scripts/run_e2e_local.sh
```

## ✅ Test Results & Quality Gates

The project enforces rigorous data and software engineering quality gates:
- **Architecture Validation:** Strict domain isolation among `user`, `catalog`, `cart`, `order`, `payment`, and `outbox` enforced via ArchUnit tests.
- **Data Quality:** Validation script asserts mathematical constraints (`SUM(payments) == GMV` for completed transactions, exact 1 row per order in `fact_orders`, zero fact multiplication).
- **Event Deduplication:** The Silver layer deduplicates events using `event_id` to prevent duplicate event records from propagating into downstream analytics.
- **Deterministic Data Verification:** Local E2E script verifies that the newly generated `order_id` is present in the DuckDB Gold fact tables.
- **Orchestration & CLI Validation:** Airflow CLI commands (`airflow dags list`, `airflow tasks list`) and DagBag checks execute with 0 import errors and 7 active tasks against the local metadata store.

## ⚠️ Known Limitations (MVP Scope)

- **Local Airflow SQLite Metadata Scope:** For local development, Airflow is configured with SQLite metadata and SequentialExecutor. While CLI inspection (`airflow dags list`, `airflow tasks list`) and DAG loading execute cleanly under the aligned 2.9.2 schema, full concurrent scheduling, task parallelization, and production backends require migrating metadata to an external PostgreSQL instance with Local/CeleryExecutor.
- **Local Infrastructure Scope:** Infrastructure runs via local Docker Compose without cloud managed services (AWS EMR, MSK, MWAA).
- **Metrics/Observability:** Prometheus/Grafana dashboards for real-time streaming metrics remain a future enhancement.

---
*Developed as a Portfolio Project demonstrating best practices in Software Engineering and Data Engineering.*
