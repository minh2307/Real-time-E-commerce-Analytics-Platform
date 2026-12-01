from dataclasses import dataclass
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.request

import duckdb
import pyarrow.parquet as pq

from analytics import queries
from analytics.config import AnalyticsConfig
from analytics.views import register_gold_views


PIPELINE_DIR = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class DataQualityCheck:
    """Represents one automated DuckDB data-quality invariant check."""

    name: str
    rule: str
    violations: int

    @property
    def passed(self) -> bool:
        return self.violations == 0


@dataclass
class DashboardSnapshot:
    """Immutable snapshot of Gold analytics, Lakehouse metrics, and DQ checks."""

    kpis: Dict[str, float]
    daily_gmv: List[Dict[str, Any]]
    product_revenue: List[Dict[str, Any]]
    category_revenue: List[Dict[str, Any]]
    payment_analytics: List[Dict[str, Any]]
    customer_analytics: List[Dict[str, Any]]
    product_views: List[Dict[str, Any]]
    recent_orders: List[Dict[str, Any]]
    lakehouse_layers: List[Dict[str, Any]]
    dq_checks: List[DataQualityCheck]
    registered_tables: List[str]


def resolve_data_paths(data_dir: Optional[os.PathLike | str] = None) -> Tuple[Path, Path]:
    """Resolves base data directory and Gold directory regardless of CWD."""
    if data_dir is not None:
        base_dir = Path(data_dir)
        return base_dir, base_dir / "gold"

    env_data_dir = os.getenv("DATA_DIR")
    base_dir = Path(env_data_dir) if env_data_dir else PIPELINE_DIR / "data"

    env_gold_dir = os.getenv("GOLD_OUTPUT_DIR")
    gold_dir = Path(env_gold_dir) if env_gold_dir else base_dir / "gold"
    return base_dir, gold_dir


def check_api_health(api_url: str = "http://127.0.0.1:8080/actuator/health", timeout_seconds: float = 0.5) -> bool:
    """Checks whether the Spring Boot operational backend responds healthy."""
    try:
        with urllib.request.urlopen(api_url, timeout=timeout_seconds) as resp:
            return resp.status == 200
    except (urllib.error.URLError, TimeoutError, ValueError, OSError):
        return False


def _count_parquet_files_and_rows(directory: Path) -> Tuple[int, int]:
    """Counts parquet files and metadata row totals under a directory tree."""
    if not directory.exists():
        return 0, 0

    parquet_files = [
        path
        for path in directory.rglob("*.parquet")
        if path.is_file() and not path.name.startswith(".")
    ]
    total_rows = 0
    for pq_file in parquet_files:
        try:
            total_rows += pq.read_metadata(pq_file).num_rows
        except OSError:
            continue
    return len(parquet_files), total_rows


def _relation_to_records(rel: duckdb.DuckDBPyRelation) -> List[Dict[str, Any]]:
    """Converts a DuckDB relation into a list of column-keyed dicts without pandas."""
    columns = [desc[0] for desc in rel.description]
    return [dict(zip(columns, row)) for row in rel.fetchall()]


def _query_records(
    conn: duckdb.DuckDBPyConnection, query_fn, required_tables: set[str], registered: set[str]
) -> List[Dict[str, Any]]:
    """Runs an analytics query only when all required Gold views exist."""
    if not required_tables.issubset(registered):
        return []
    return _relation_to_records(query_fn(conn))


def _evaluate_dq_checks(conn: duckdb.DuckDBPyConnection, registered: set[str]) -> List[DataQualityCheck]:
    """Evaluates core mathematical and grain invariants over Gold views."""
    checks: List[DataQualityCheck] = []

    if "fact_orders" in registered:
        gmv_violations = conn.execute(
            """
            SELECT COUNT(*) FROM fact_orders
            WHERE (is_paid = TRUE AND gmv_amount <= 0)
               OR (is_paid = FALSE AND gmv_amount > 0)
            """
        ).fetchone()[0]
        checks.append(
            DataQualityCheck(
                name="GMV Paid-Only Rule",
                rule="gmv_amount > 0 iff is_paid = TRUE",
                violations=int(gmv_violations),
            )
        )

        dup_orders = conn.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT order_id, COUNT(*) AS cnt
                FROM fact_orders
                GROUP BY order_id
                HAVING cnt > 1
            )
            """
        ).fetchone()[0]
        checks.append(
            DataQualityCheck(
                name="Order Grain Uniqueness",
                rule="Exactly 1 row per order_id in fact_orders",
                violations=int(dup_orders),
            )
        )

    if {"fact_orders", "fact_payments"}.issubset(registered):
        gmv_mismatch = conn.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT o.order_id, o.gmv_amount, COALESCE(SUM(p.payment_amount), 0) AS total_paid
                FROM fact_orders o
                LEFT JOIN fact_payments p
                    ON o.order_key = p.order_key AND p.status = 'COMPLETED'
                WHERE o.is_paid = TRUE
                GROUP BY o.order_id, o.gmv_amount
                HAVING ABS(o.gmv_amount - total_paid) > 0.01
            )
            """
        ).fetchone()[0]
        checks.append(
            DataQualityCheck(
                name="Payment-to-GMV Reconciliation",
                rule="SUM(COMPLETED payments) == fact_orders.gmv_amount",
                violations=int(gmv_mismatch),
            )
        )

    if {"fact_orders", "fact_order_items"}.issubset(registered):
        item_mismatch = conn.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT o.order_id, o.total_amount, SUM(i.line_total_amount) AS items_sum
                FROM fact_orders o
                JOIN fact_order_items i ON o.order_key = i.order_key
                GROUP BY o.order_id, o.total_amount
                HAVING ABS(o.total_amount - items_sum) > 0.01
            )
            """
        ).fetchone()[0]
        checks.append(
            DataQualityCheck(
                name="Order Total vs Line Items",
                rule="fact_orders.total_amount == SUM(line_total_amount)",
                violations=int(item_mismatch),
            )
        )

    return checks


def _build_lakehouse_inventory(
    conn: duckdb.DuckDBPyConnection, base_dir: Path, gold_dir: Path, registered: set[str]
) -> List[Dict[str, Any]]:
    """Collects file counts and row counts across Bronze, Silver, Quarantine, and Gold."""
    rows: List[Dict[str, Any]] = []
    for layer_name, subdir in [
        ("Bronze", "bronze"),
        ("Silver", "silver"),
        ("Quarantine", "quarantine"),
    ]:
        file_count, row_count = _count_parquet_files_and_rows(base_dir / subdir)
        rows.append(
            {
                "Layer": layer_name,
                "Dataset": f"{subdir}/ (Parquet)",
                "Parquet Files": file_count,
                "Rows": row_count,
            }
        )

    gold_datasets = [
        ("dim_customers", "dimensions"),
        ("dim_categories", "dimensions"),
        ("dim_products", "dimensions"),
        ("fact_orders", "facts"),
        ("fact_order_items", "facts"),
        ("fact_payments", "facts"),
        ("fact_product_views", "facts"),
    ]
    for dataset, parent in gold_datasets:
        file_count, _ = _count_parquet_files_and_rows(gold_dir / parent / dataset)
        row_count = (
            int(conn.execute(f"SELECT COUNT(*) FROM {dataset}").fetchone()[0])
            if dataset in registered
            else 0
        )
        rows.append(
            {
                "Layer": "Gold",
                "Dataset": dataset,
                "Parquet Files": file_count,
                "Rows": row_count,
            }
        )
    return rows


def load_dashboard_snapshot(data_dir: Optional[os.PathLike | str] = None) -> DashboardSnapshot:
    """Loads all metrics, tables, and DQ checks from Parquet via in-memory DuckDB."""
    base_dir, gold_dir = resolve_data_paths(data_dir)
    config = AnalyticsConfig(gold_output_dir=str(gold_dir), duckdb_path=":memory:")

    conn = duckdb.connect(database=":memory:")
    try:
        if gold_dir.exists():
            register_gold_views(conn, config)

        registered_list = sorted(row[0] for row in conn.execute("SHOW TABLES").fetchall())
        registered = set(registered_list)

        kpis_rows = _query_records(
            conn,
            queries.get_kpis,
            {"fact_orders", "fact_order_items", "fact_product_views"},
            registered,
        )
        if kpis_rows:
            row = kpis_rows[0]
            total_orders = int(row["total_orders"])
            paid_orders = int(row["paid_orders"])
            gmv = float(row["gmv"])
            total_items_sold = int(row["total_items_sold"])
            total_product_views = int(row["total_product_views"])
        else:
            total_orders = paid_orders = total_items_sold = total_product_views = 0
            gmv = 0.0

        kpis = {
            "total_orders": total_orders,
            "paid_orders": paid_orders,
            "gmv": gmv,
            "total_items_sold": total_items_sold,
            "total_product_views": total_product_views,
            "conversion_rate": (paid_orders / total_orders * 100.0) if total_orders else 0.0,
            "avg_order_value": (gmv / paid_orders) if paid_orders else 0.0,
        }

        daily_gmv = _query_records(conn, queries.get_daily_gmv, {"fact_orders"}, registered)
        product_revenue = _query_records(
            conn,
            queries.get_product_revenue,
            {"fact_order_items", "fact_orders", "dim_products"},
            registered,
        )
        category_revenue = _query_records(
            conn,
            queries.get_category_revenue,
            {"fact_order_items", "fact_orders", "dim_products", "dim_categories"},
            registered,
        )
        payment_analytics = _query_records(
            conn, queries.get_payment_analytics, {"fact_payments"}, registered
        )
        customer_analytics = _query_records(
            conn,
            queries.get_customer_analytics,
            {"fact_orders", "dim_customers"},
            registered,
        )
        product_views = _query_records(
            conn,
            queries.get_product_views,
            {"fact_product_views", "dim_products"},
            registered,
        )

        if {"fact_orders", "dim_customers"}.issubset(registered):
            recent_rel = conn.sql(
                """
                SELECT
                    o.order_id,
                    COALESCE(c.email, 'Unknown (-1)') AS customer_email,
                    o.order_date,
                    o.is_paid,
                    o.total_amount,
                    o.gmv_amount
                FROM fact_orders o
                LEFT JOIN dim_customers c ON o.customer_key = c.customer_key
                ORDER BY o.order_date DESC, o.is_paid DESC, o.order_id ASC
                LIMIT 25
                """
            )
            recent_orders = _relation_to_records(recent_rel)
        else:
            recent_orders = []

        dq_checks = _evaluate_dq_checks(conn, registered)
        lakehouse_layers = _build_lakehouse_inventory(conn, base_dir, gold_dir, registered)

        return DashboardSnapshot(
            kpis=kpis,
            daily_gmv=daily_gmv,
            product_revenue=product_revenue,
            category_revenue=category_revenue,
            payment_analytics=payment_analytics,
            customer_analytics=customer_analytics,
            product_views=product_views,
            recent_orders=recent_orders,
            lakehouse_layers=lakehouse_layers,
            dq_checks=dq_checks,
            registered_tables=registered_list,
        )
    finally:
        conn.close()
