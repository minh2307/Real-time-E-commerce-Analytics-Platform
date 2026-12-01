from datetime import datetime
import html
from pathlib import Path
import sys

import altair as alt
import streamlit as st

# Ensure data-pipeline root is importable regardless of working directory.
PIPELINE_ROOT = Path(__file__).resolve().parents[1]
if str(PIPELINE_ROOT) not in sys.path:
    sys.path.insert(0, str(PIPELINE_ROOT))

from analytics.dashboard_data import (  # noqa: E402
    DashboardSnapshot,
    check_api_health,
    load_dashboard_snapshot,
)


st.set_page_config(
    page_title="Real-time E-commerce Lakehouse Monitor",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="collapsed",
)


def _inject_styles() -> None:
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 2.2rem;
            padding-bottom: 1.6rem;
            max-width: 1380px;
        }
        div[data-testid="stMetric"] {
            background-color: #f8fafc;
            border: 1px solid #e2e8f0;
            border-radius: 10px;
            padding: 14px 18px;
        }
        div[data-testid="stMetricLabel"] {
            font-size: 0.85rem;
            color: #475569;
            font-weight: 600;
        }
        div[data-testid="stMetricValue"] {
            font-size: 1.7rem;
            color: #0f172a;
        }
        .status-pill {
            display: inline-block;
            padding: 4px 10px;
            border-radius: 999px;
            font-size: 0.78rem;
            font-weight: 600;
            border: 1px solid transparent;
        }
        .pill-ok {
            background-color: #ecfdf5;
            color: #047857;
            border-color: #a7f3d0;
        }
        .pill-warn {
            background-color: #f1f5f9;
            color: #475569;
            border-color: #cbd5e1;
        }
        .pill-fail {
            background-color: #fef2f2;
            color: #b91c1c;
            border-color: #fecaca;
        }
        .section-caption {
            color: #64748b;
            font-size: 0.88rem;
            margin-top: -0.4rem;
            margin-bottom: 0.9rem;
        }
        .dq-card {
            display: flex;
            align-items: center;
            justify-content: space-between;
            background: #f8fafc;
            border: 1px solid #e2e8f0;
            border-radius: 8px;
            padding: 10px 14px;
            margin-bottom: 8px;
        }
        .dq-title {
            font-weight: 600;
            font-size: 0.92rem;
            color: #0f172a;
        }
        .dq-rule {
            font-size: 0.8rem;
            color: #64748b;
            font-family: monospace;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


@st.cache_data(ttl=15)
def _cached_snapshot() -> DashboardSnapshot:
    return load_dashboard_snapshot()


@st.cache_data(ttl=10)
def _cached_api_status() -> bool:
    return check_api_health()


def _render_header() -> None:
    col_title, col_actions = st.columns([4, 1.4])
    with col_title:
        st.markdown("## Real-time E-commerce Lakehouse Monitor")
        st.markdown(
            '<p class="section-caption">Spring Boot Outbox → Apache Kafka (KRaft) → PySpark Medallion Parquet → DuckDB Gold Analytics</p>',
            unsafe_allow_html=True,
        )

    with col_actions:
        api_online = _cached_api_status()
        pill_class = "pill-ok" if api_online else "pill-warn"
        pill_label = "Backend API: UP (:8080)" if api_online else "Backend API: Offline"
        st.markdown(
            f'<div style="text-align:right; margin-top:10px; margin-bottom:6px;"><span class="status-pill {pill_class}">{pill_label}</span></div>',
            unsafe_allow_html=True,
        )
        if st.button("Refresh Lakehouse", width="stretch"):
            st.cache_data.clear()
            st.rerun()


def _render_kpis(snapshot: DashboardSnapshot) -> None:
    kpis = snapshot.kpis
    total_orders = int(kpis["total_orders"])
    paid_orders = int(kpis["paid_orders"])
    gmv = float(kpis["gmv"])
    items_sold = int(kpis["total_items_sold"])
    dq_passed = sum(1 for c in snapshot.dq_checks if c.passed)
    dq_total = len(snapshot.dq_checks)

    quarantine_rows = 0
    if not snapshot.lakehouse_layers.empty:
        q_match = snapshot.lakehouse_layers[snapshot.lakehouse_layers["Layer"] == "Quarantine"]
        if not q_match.empty:
            quarantine_rows = int(q_match.iloc[0]["Rows"])

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Total GMV (Paid Only)", f"${gmv:,.2f}", f"AOV ${kpis['avg_order_value']:,.2f}")
    c2.metric("Paid / Total Orders", f"{paid_orders} / {total_orders}", f"{kpis['conversion_rate']:.1f}% paid")
    c3.metric("Units Sold (Items)", f"{items_sold:,}", f"{int(kpis['total_product_views'])} views")
    c4.metric("Quarantine Records", f"{quarantine_rows:,}", "Silver schema gate")
    c5.metric(
        "DuckDB DQ Gate",
        f"{dq_passed} / {dq_total} PASS" if dq_total else "N/A",
        "Zero violations" if dq_total and dq_passed == dq_total else "Check details",
    )


def _render_charts(snapshot: DashboardSnapshot) -> None:
    left, right = st.columns([1.45, 1])

    with left:
        st.subheader("Daily GMV & Order Volume")
        if snapshot.daily_gmv.empty:
            st.info("No Gold `fact_orders` records found yet.")
        else:
            df_daily = snapshot.daily_gmv.copy()
            df_daily["date_str"] = df_daily["date"].astype(str)

            base = alt.Chart(df_daily).encode(
                x=alt.X("date_str:N", title="Order Date", axis=alt.Axis(labelAngle=0))
            )
            bars = base.mark_bar(color="#2563eb", cornerRadiusTopLeft=5, cornerRadiusTopRight=5, size=42).encode(
                y=alt.Y("gmv:Q", title="GMV (USD)", scale=alt.Scale(domainMax=float(df_daily["gmv"].max()) * 1.15)),
                tooltip=[
                    alt.Tooltip("date_str:N", title="Date"),
                    alt.Tooltip("gmv:Q", title="GMV ($)", format=",.2f"),
                    alt.Tooltip("paid_orders_count:Q", title="Paid Orders"),
                    alt.Tooltip("orders_count:Q", title="Total Orders"),
                ],
            )
            labels = base.mark_text(dy=-8, fontSize=12, fontWeight="bold", color="#1e293b").encode(
                y=alt.Y("gmv:Q"),
                text=alt.Text("gmv:Q", format="$,.0f"),
            )
            chart = (bars + labels).properties(height=270)
            st.altair_chart(chart, width="stretch")

    with right:
        st.subheader("Payment Attempts vs. GMV Isolation")
        if snapshot.payment_analytics.empty:
            st.info("No Gold `fact_payments` records found yet.")
        else:
            df_pay = snapshot.payment_analytics.copy()
            pay_chart = (
                alt.Chart(df_pay)
                .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, size=28)
                .encode(
                    y=alt.Y("payment_status:N", title=None, sort=["COMPLETED", "FAILED"]),
                    x=alt.X("payment_amount:Q", title="Total Amount (USD)"),
                    color=alt.Color(
                        "payment_status:N",
                        scale=alt.Scale(domain=["COMPLETED", "FAILED"], range=["#10b981", "#ef4444"]),
                        legend=None,
                    ),
                    tooltip=[
                        alt.Tooltip("payment_method:N", title="Method"),
                        alt.Tooltip("payment_status:N", title="Status"),
                        alt.Tooltip("payment_attempts:Q", title="Attempts"),
                        alt.Tooltip("payment_amount:Q", title="Amount ($)", format=",.2f"),
                    ],
                )
                .properties(height=150)
            )
            st.altair_chart(pay_chart, width="stretch")
            st.dataframe(
                df_pay.rename(
                    columns={
                        "payment_method": "Method",
                        "payment_status": "Status",
                        "payment_attempts": "Attempts",
                        "payment_amount": "Amount ($)",
                    }
                ),
                hide_index=True,
                width="stretch",
            )


def _render_medallion_and_dq(snapshot: DashboardSnapshot) -> None:
    left, right = st.columns(2)

    with left:
        st.subheader("Medallion Lakehouse Inventory")
        st.dataframe(snapshot.lakehouse_layers, hide_index=True, width="stretch", height=388)

    with right:
        st.subheader("Automated Data Quality Gate")
        if not snapshot.dq_checks:
            st.info("No Gold tables registered yet for DQ assertions.")
        else:
            cards_html = []
            for check in snapshot.dq_checks:
                pill_cls = "pill-ok" if check.passed else "pill-fail"
                status_text = "PASS (0 violations)" if check.passed else f"FAIL ({check.violations})"
                cards_html.append(
                    f"""
                    <div class="dq-card">
                      <div>
                        <div class="dq-title">{html.escape(check.name)}</div>
                        <div class="dq-rule">{html.escape(check.rule)}</div>
                      </div>
                      <span class="status-pill {pill_cls}">{status_text}</span>
                    </div>
                    """
                )
            st.markdown("".join(cards_html), unsafe_allow_html=True)


def _render_detail_tabs(snapshot: DashboardSnapshot) -> None:
    st.subheader("Warehouse Drill-down")
    tab_orders, tab_products, tab_customers = st.tabs(
        ["Recent Orders (Gold)", "Products & Categories", "Customers (SCD1 + Unknown -1)"]
    )

    with tab_orders:
        if snapshot.recent_orders.empty:
            st.info("No order facts available.")
        else:
            df_orders = snapshot.recent_orders.copy()
            df_orders["order_date"] = df_orders["order_date"].astype(str)
            st.dataframe(
                df_orders.rename(
                    columns={
                        "order_id": "Order ID",
                        "customer_email": "Customer",
                        "order_date": "Order Date",
                        "is_paid": "Paid",
                        "total_amount": "Total ($)",
                        "gmv_amount": "GMV ($)",
                    }
                ),
                hide_index=True,
                width="stretch",
                height=280,
            )

    with tab_products:
        p_col, c_col = st.columns(2)
        with p_col:
            st.markdown("**Product Revenue**")
            if snapshot.product_revenue.empty:
                st.info("No paid product items yet.")
            else:
                st.dataframe(snapshot.product_revenue, hide_index=True, width="stretch")
        with c_col:
            st.markdown("**Category Revenue**")
            if snapshot.category_revenue.empty:
                st.info("No paid category items yet.")
            else:
                st.dataframe(snapshot.category_revenue, hide_index=True, width="stretch")

    with tab_customers:
        if snapshot.customer_analytics.empty:
            st.info("No customer analytics rows yet.")
        else:
            st.dataframe(snapshot.customer_analytics, hide_index=True, width="stretch")


def main() -> None:
    _inject_styles()
    _render_header()

    snapshot = _cached_snapshot()
    _render_kpis(snapshot)
    st.markdown("")
    _render_charts(snapshot)
    _render_medallion_and_dq(snapshot)
    _render_detail_tabs(snapshot)

    st.caption(
        f"Snapshot loaded from Gold Parquet via DuckDB · {len(snapshot.registered_tables)} Gold views active · Refreshed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )


if __name__ == "__main__":
    main()
