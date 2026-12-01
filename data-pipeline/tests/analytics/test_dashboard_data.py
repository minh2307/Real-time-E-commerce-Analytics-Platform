import os
from tempfile import TemporaryDirectory
import pyarrow as pa
import pyarrow.parquet as pq

from analytics.dashboard_data import load_dashboard_snapshot


def _write_parquet(path: str, table: pa.Table) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(table, path)


def _seed_sample_lakehouse(base_dir: str) -> None:
    gold_dir = os.path.join(base_dir, "gold")

    _write_parquet(
        os.path.join(base_dir, "bronze", "ingestion_date=2026-12-01", "part1.parquet"),
        pa.table({"event_id": ["e1", "e2", "e3"]}),
    )
    _write_parquet(
        os.path.join(base_dir, "silver", "ingestion_date=2026-12-01", "part1.parquet"),
        pa.table({"event_id": ["e1", "e2"]}),
    )

    _write_parquet(
        os.path.join(gold_dir, "dimensions/dim_customers/part1.parquet"),
        pa.table(
            {
                "customer_key": [1, -1],
                "customer_id": ["c1", "-1"],
                "email": ["buyer@example.com", "Unknown"],
                "username": ["buyer", "unk"],
                "full_name": ["Buyer One", "Unknown"],
                "role": ["USER", "NONE"],
                "status": ["ACTIVE", "NONE"],
                "registration_date": [None, None],
            }
        ),
    )
    _write_parquet(
        os.path.join(gold_dir, "dimensions/dim_categories/part1.parquet"),
        pa.table(
            {
                "category_key": [1],
                "category_id": ["cat1"],
                "name": ["Electronics"],
                "slug": ["electronics"],
                "parent_category_id": [None],
                "description": ["Devices"],
            }
        ),
    )
    _write_parquet(
        os.path.join(gold_dir, "dimensions/dim_products/part1.parquet"),
        pa.table(
            {
                "product_key": [1],
                "product_id": ["prod1"],
                "sku": ["SKU-1"],
                "title": ["Mechanical Keyboard"],
                "description": ["Tactile"],
                "category_key": [1],
                "category_id": ["cat1"],
                "current_price": [100.0],
                "is_active": [True],
            }
        ),
    )
    _write_parquet(
        os.path.join(gold_dir, "facts/fact_orders/part1.parquet"),
        pa.table(
            {
                "order_key": [101, 102],
                "order_id": ["ord-1", "ord-2"],
                "customer_key": [1, -1],
                "order_date": ["2026-12-01", "2026-12-01"],
                "paid_date": ["2026-12-01", None],
                "status_key": [2, 1],
                "subtotal_amount": [200.0, 50.0],
                "tax_amount": [0.0, 0.0],
                "shipping_amount": [0.0, 0.0],
                "total_amount": [200.0, 50.0],
                "gmv_amount": [200.0, 0.0],
                "is_paid": [True, False],
                "updated_at": [None, None],
                "cancelled_at": [None, None],
            }
        ),
    )
    _write_parquet(
        os.path.join(gold_dir, "facts/fact_order_items/part1.parquet"),
        pa.table(
            {
                "order_item_key": [1001, 1002],
                "order_key": [101, 102],
                "product_key": [1, 1],
                "order_date": ["2026-12-01", "2026-12-01"],
                "product_sku_snapshot": ["SKU-1", "SKU-1"],
                "product_title_snapshot": ["Mechanical Keyboard", "Mechanical Keyboard"],
                "unit_price_snapshot": [100.0, 50.0],
                "quantity": [2, 1],
                "line_total_amount": [200.0, 50.0],
            }
        ),
    )
    _write_parquet(
        os.path.join(gold_dir, "facts/fact_payments/part1.parquet"),
        pa.table(
            {
                "payment_key": [501, 502],
                "payment_id": ["pay-1", "pay-2"],
                "order_key": [101, 101],
                "customer_key": [1, 1],
                "payment_date": ["2026-12-01", "2026-12-01"],
                "attempt_number": [1, 2],
                "status": ["FAILED", "COMPLETED"],
                "payment_amount": [200.0, 200.0],
                "currency": ["USD", "USD"],
                "payment_method": ["CREDIT_CARD", "CREDIT_CARD"],
                "error_code": ["GATEWAY_ERR", None],
                "created_at": [None, None],
            }
        ),
    )
    _write_parquet(
        os.path.join(gold_dir, "facts/fact_product_views/part1.parquet"),
        pa.table(
            {
                "view_key": [901],
                "event_id": ["evt-view-1"],
                "customer_key": [1],
                "product_key": [1],
                "view_date": ["2026-12-01"],
                "session_token": ["sess-1"],
                "created_at": [None],
            }
        ),
    )


def test_load_dashboard_snapshot_valid():
    with TemporaryDirectory() as tmpdir:
        _seed_sample_lakehouse(tmpdir)
        snap = load_dashboard_snapshot(tmpdir)

        assert snap.kpis["total_orders"] == 2
        assert snap.kpis["paid_orders"] == 1
        assert snap.kpis["gmv"] == 200.0
        assert snap.kpis["total_items_sold"] == 3
        assert snap.kpis["total_product_views"] == 1
        assert len(snap.dq_checks) == 4
        assert all(c.passed for c in snap.dq_checks)
        assert not snap.recent_orders.empty

        bronze_row = snap.lakehouse_layers[snap.lakehouse_layers["Layer"] == "Bronze"].iloc[0]
        quarantine_row = snap.lakehouse_layers[snap.lakehouse_layers["Layer"] == "Quarantine"].iloc[0]
        assert int(bronze_row["Rows"]) == 3
        assert int(quarantine_row["Rows"]) == 0


def test_load_dashboard_snapshot_empty_dir():
    with TemporaryDirectory() as tmpdir:
        snap = load_dashboard_snapshot(tmpdir)
        assert snap.kpis["total_orders"] == 0
        assert snap.kpis["gmv"] == 0.0
        assert snap.dq_checks == []
        assert snap.recent_orders.empty
