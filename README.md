# Real-time E-commerce Analytics Platform

[![CI/CD Pipeline](https://github.com/minh2307/Real-time-E-commerce-Analytics-Platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/minh2307/Real-time-E-commerce-Analytics-Platform/actions/workflows/ci.yml)
![Java](https://img.shields.io/badge/Java-21-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.3.4-brightgreen)
![PySpark](https://img.shields.io/badge/PySpark-3.5.1-E25A1C)
![DuckDB](https://img.shields.io/badge/DuckDB-1.5.6-FFF000)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.3.1%20KRaft-231F20)

An end-to-end **Operational (OLTP) + Analytical (OLAP)** e-commerce platform built to decouple transactional business workflows from analytical reporting. Domain state changes are captured atomically via the **Transactional Outbox Pattern**, streamed through **Apache Kafka**, processed through a **Medallion Lakehouse (Bronze → Silver → Gold)** using Python and **PySpark**, validated/queried with **DuckDB**, and surfaced in a lightweight **Streamlit** Lakehouse Monitor.

![Real-time E-commerce Lakehouse Monitor](assets/dashboard-preview.png)

---

## Problem & Design Motivation

Running analytical aggregations directly against an operational PostgreSQL database introduces lock contention on checkout/payment paths, forces 3NF transactional schemas to serve OLAP queries, and loses point-in-time event history.

To avoid coupling analytics to OLTP tables—and to avoid unreliable dual-writes between PostgreSQL and Kafka—this system separates responsibilities into two zones connected by an asynchronous event stream:

1. **Operational Zone (Spring Boot Modular Monolith):** Handles user auth, catalog, inventory, cart, orders, and payments with strong transactional consistency, `Idempotency-Key` protection, and an `outbox_events` table committed in the same database transaction.
2. **Analytical Zone (Medallion Lakehouse):** Consumes events from Kafka (`ecommerce.events`) into raw partitioned Parquet (Bronze), quarantines invalid records and deduplicates by `event_id` (Silver), builds a Kimball Star Schema (Gold), and enforces mathematical revenue/grain invariants in DuckDB before reporting.

---

## System Architecture

```mermaid
flowchart TB
    Client["Client / E2E Traffic Simulator"] --> API

    subgraph OLTP["Operational Zone (Java 21 + Spring Boot 3.3.4)"]
        API["REST APIs (Auth, Catalog, Inventory, Cart, Order, Payment)"]
        API -->|"JDBC + Flyway (V1..V9)"| PG[("PostgreSQL 16 (3NF Tables)")]
        API -->|"Same Local Tx"| Outbox[("outbox_events Table")]
        Poller["OutboxPoller (@Scheduled 2s, batch 50)"] -->|"Poll PENDING"| Outbox
    end

    Poller -->|"Keyed by aggregate_id"| Kafka["Apache Kafka 4.3.1 KRaft (ecommerce.events)"]

    subgraph OLAP["Analytical Zone (Python + PySpark + DuckDB)"]
        Bronze["Bronze Consumer (confluent-kafka -> PyArrow Parquet)"]
        Silver["Silver Job (PySpark 3.5.1: Validate & Deduplicate)"]
        Quarantine[("Quarantine Parquet")]
        Gold["Gold Job (PySpark 3.5.1: Kimball Star Schema)"]
        DuckDB[("DuckDB 1.5.6 (Parquet Views & DQ Gate)")]

        Bronze -->|"Partitioned: ingestion_date / hour"| Silver
        Silver -->|"Missing fields / bad timestamp"| Quarantine
        Silver -->|"Dedup by event_id"| Gold
        Gold -->|"Atomic Parquet Overwrite"| DuckDB
    end

    Kafka --> Bronze
    Airflow["Apache Airflow 2.9.2 DAG (ecommerce_local_e2e)"] -.->|"Orchestrates E2E"| Bronze
    Airflow -.-> Silver
    Airflow -.-> Gold
    Airflow -.-> DuckDB
```

---

## Key Engineering Components

### 1. Operational Backend (`backend/`)
- **Modular Monolith with Enforced Boundaries:** Organized into `user`, `catalog`, `inventory`, `cart`, `order`, `payment`, `outbox`, `security`, and `common` packages. **ArchUnit (`ArchitectureTest`)** enforces cross-module boundaries, blocks controllers from accessing repositories directly, and isolates domain packages from JDBC and Spring MVC dependencies.
- **Persistence & Migrations:** Spring JDBC (`JdbcTemplate` / SQL) with **Flyway** migrations (`V1` through `V9`) on **PostgreSQL 16**.
- **Security & Concurrency Controls:**
  - Stateless **JWT authentication** (`jjwt 0.12.3`) with Spring Security.
  - **Optimistic locking** on inventory restocking and reservation.
  - **Idempotent APIs:** `Idempotency-Key` enforcement on order creation (`POST /api/v1/orders`), order cancellation (`POST /api/v1/orders/{orderId}/cancel`), and payment processing (`POST /api/payments`, backed by `uq_payment_idempotency`).
- **Transactional Outbox (`outbox/`):**
  - Business writes and outbox event inserts (`USER_REGISTERED`, `CATEGORY_CREATED`, `PRODUCT_CREATED`, `PRODUCT_VIEWED`, `ORDER_CREATED`, `ORDER_PAID`, `ORDER_CANCELLED`, `PAYMENT_COMPLETED`) share a single ACID transaction.
  - `OutboxPoller` polls `PENDING` rows every 2 seconds (`BATCH_SIZE = 50`, `MAX_RETRIES = 3`) and publishes JSON envelopes via `KafkaEventPublisher` outside the database transaction, using `aggregate_id` as the Kafka partition key to preserve per-aggregate ordering.

### 2. Data Pipeline & Star Schema (`data-pipeline/`)
- **Bronze (`bronze/`):** Python `confluent-kafka` consumer (`consumer.py` continuous mode and `run_batch.py` finite batch mode) writes raw event payloads alongside Kafka metadata (`kafka_topic`, `kafka_partition`, `kafka_offset`, `ingestion_timestamp`) to Parquet using PyArrow, partitioned by `ingestion_date` and `hour`.
- **Silver (`silver/`):** PySpark job enforces schema validation (`REQUIRED_FIELDS` and `occurred_at` timestamp parsing), routes malformed rows to a dedicated **Quarantine** Parquet directory, and deduplicates valid events by `event_id` deterministically (`ingestion_timestamp ASC, kafka_partition ASC, kafka_offset ASC`).
- **Gold (`gold/`):** Builds a **Kimball Star Schema** with deterministic `xxhash64` surrogate keys and atomic temporary-directory Parquet swaps (`merge.py`):
  - **Dimensions (SCD Type 1):** `dim_customers`, `dim_categories`, `dim_products` (with `-1` unknown-member fallback).
  - **Facts:** `fact_orders` (1 row per order; GMV recognized strictly on `ORDER_PAID`, never prematurely on `PAYMENT_COMPLETED`), `fact_order_items`, `fact_payments`, `fact_product_views`.
- **DuckDB Analytics & Quality Gate (`analytics/`, `validate_analytics.py`):**
  - Registers Gold Parquet directories as DuckDB views and runs 7 analytical SQL reports (`kpis`, `daily_gmv`, `product_revenue`, `category_revenue`, `payment_analytics`, `product_views`, `customer_analytics`).
  - Asserts core warehouse invariants: zero duplicate `order_id` rows, `gmv_amount > 0` iff `is_paid = TRUE`, `SUM(COMPLETED payments) == gmv_amount` (preventing fact multiplication across payment retries), `total_amount == SUM(line_total_amount)`, positive `unit_price_snapshot`, and E2E order verification.
- **Lakehouse Monitor Dashboard (`dashboard/app.py`, `analytics/dashboard_data.py`):**
  - Lightweight **Streamlit + Altair** observability UI reading directly from Gold Parquet via in-memory DuckDB (avoiding file lock conflicts with pipeline runs), displaying GMV KPIs, payment failure isolation, Medallion layer row counts, automated DQ Gate status, and recent Gold orders.

### 3. Orchestration & CI/CD
- **Apache Airflow (`data-pipeline/dags/ecommerce_local_e2e.py`):** Local DAG (`ecommerce_local_e2e`) coordinating infrastructure checks, traffic simulation, Bronze batch ingestion, Silver & Gold PySpark jobs, DuckDB validation, and storage profiling.
- **GitHub Actions (`.github/workflows/ci.yml`):** Automated pipeline running `backend-tests` (Java 21 + PostgreSQL 16 service container + `./gradlew clean test`) and `data-pipeline-tests` (Python 3.12 + `pytest tests/`).

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Backend** | Java 21, Spring Boot 3.3.4, Spring Security, Spring JDBC, JWT (`jjwt`), Flyway, Gradle |
| **Database & Messaging** | PostgreSQL 16, Apache Kafka 4.3.1 (KRaft mode) |
| **Data Processing** | Python 3.12, PySpark 3.5.1, PyArrow 15.0.0, `confluent-kafka` 2.3.0 |
| **Analytics & Orchestration** | DuckDB 1.5.6, Apache Airflow 2.9.2, Streamlit 1.67.0, Altair |
| **Testing & Infrastructure** | JUnit 5, ArchUnit 1.3.0, Pytest, Docker Compose, GitHub Actions |

---

## Project Structure

```text
.
├── .github/workflows/ci.yml     # GitHub Actions CI (backend + data-pipeline tests)
├── backend/                     # Spring Boot 3.3 modular monolith + Flyway migrations (V1..V9)
├── data-pipeline/
│   ├── bronze/                  # Kafka -> PyArrow Parquet ingestion (daemon & batch)
│   ├── silver/                  # PySpark validation, quarantine, and event_id deduplication
│   ├── gold/                    # PySpark Kimball Star Schema modeling & atomic Parquet merge
│   ├── analytics/               # DuckDB connection, view registration, SQL reports & dashboard data
│   ├── dashboard/               # Streamlit + Altair Lakehouse monitoring UI
│   ├── dags/                    # Airflow local E2E DAG (ecommerce_local_e2e.py)
│   ├── scripts/                 # E2E data helpers
│   ├── tests/                   # Pytest unit & integration suite (Bronze/Silver/Gold/Analytics)
│   └── validate_*.py            # Layer & E2E data quality validation gates
├── assets/                      # Dashboard preview screenshot
├── infra/docker-compose.yml     # Profiled local stack (backend: Postgres/Redis, events: Kafka)
└── test/e2e/                    # Real HTTP traffic simulator (register -> checkout -> payment)
```

---

## Running Locally

### Prerequisites
- Docker & Docker Compose
- Java 21+
- Python 3.12

### 1. Start Infrastructure
The infrastructure uses Compose profiles in `infra/docker-compose.yml` to manage local memory usage:

```bash
cp .env.example .env
docker compose -f infra/docker-compose.yml --profile backend --profile events up -d
docker compose -f infra/docker-compose.yml --profile backend --profile events ps
```

*(Default ports: PostgreSQL on `15432`, Redis on `16379`, Kafka on `9092`.)*

### 2. Start the Spring Boot Backend
```bash
cd backend
./gradlew bootRun
```
The API starts on `http://localhost:8080` and automatically applies Flyway migrations `V1`–`V9`.

### 3. Set Up the Python Data Pipeline Environment
```bash
python3.12 -m venv data-pipeline/.venv-de
./data-pipeline/.venv-de/bin/pip install -r data-pipeline/requirements.txt
# Optional: install dashboard dependencies
./data-pipeline/.venv-de/bin/pip install -r data-pipeline/requirements-dashboard.txt
```

### 4. Generate Real Application Traffic
Simulates user registration, category/product creation, inventory restock, cart checkout, and idempotent payment through the REST API:

```bash
export PYTHONPATH=$(pwd)/data-pipeline
./data-pipeline/.venv-de/bin/python test/e2e/simulate_app_traffic.py
```

### 5. Run the Medallion Pipeline & DuckDB Validation Gate
```bash
export DATA_DIR=$(pwd)/data-pipeline/data
export PYTHONPATH=$(pwd)/data-pipeline
export PYSPARK_PYTHON=$(pwd)/data-pipeline/.venv-de/bin/python
export PYSPARK_DRIVER_PYTHON=$(pwd)/data-pipeline/.venv-de/bin/python

# 1. Bronze: consume available events from Kafka into raw Parquet
./data-pipeline/.venv-de/bin/python -m bronze.run_batch

# 2. Silver: validate, quarantine malformed records, and deduplicate
./data-pipeline/.venv-de/bin/python -m silver.main

# 3. Gold: build Kimball Star Schema dimensions and facts
./data-pipeline/.venv-de/bin/python -m gold.main

# 4. Analytics & Quality Gate: query DuckDB views and assert invariants
./data-pipeline/.venv-de/bin/python data-pipeline/validate_analytics.py
```

Alternatively, trigger the `ecommerce_local_e2e` DAG in a local Apache Airflow instance using `data-pipeline/dags/ecommerce_local_e2e.py`, or run `./scripts/run_e2e_local.sh`.

### 6. Launch the Streamlit Analytics Dashboard
```bash
./data-pipeline/.venv-de/bin/python -m streamlit run data-pipeline/dashboard/app.py
```
Open `http://localhost:8501` to inspect GMV trends, payment isolation, Medallion layer row counts, and live DuckDB Data Quality checks.

---

## Testing & Verification

### Backend Tests (JUnit 5 + ArchUnit)
Requires PostgreSQL running on `localhost:15432` (via `--profile backend`):
```bash
cd backend
./gradlew clean test
```

### Data Pipeline Tests (Pytest)
39 automated tests covering Bronze ingestion, Silver validation/dedup, Gold Star Schema & GMV rules, DuckDB analytical queries, and the dashboard snapshot loader:
```bash
cd data-pipeline
export PYTHONPATH=$(pwd)
export DATA_DIR=$(pwd)/data
export PYSPARK_PYTHON=$(pwd)/.venv-de/bin/python
export PYSPARK_DRIVER_PYTHON=$(pwd)/.venv-de/bin/python
./.venv-de/bin/pytest tests/
```

---

## Current Limitations & Planned Improvements

- **Redis Usage:** Redis 7 is provisioned in `infra/docker-compose.yml` (`backend` profile) for future product catalog / session caching, but is not yet wired into Spring Boot services.
- **Single-Node Local Infrastructure:** Kafka runs as a single KRaft broker (`replication_factor=1`), and Airflow runs locally outside `infra/docker-compose.yml`.
- **Observability & DLQ Handling:** Prometheus/Grafana metrics and automated replay tooling for `FAILED` outbox rows / Silver quarantine records are planned next steps.
