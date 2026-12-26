"""Sales and pipeline health, read from the warehouse."""
import os

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

BLUE, ORANGE = "#257de0", "#f47230"
st.set_page_config(page_title="Order pipeline", layout="wide")


@st.cache_data(ttl=15)
def query(sql, params=()):
    with psycopg.connect(os.environ["WAREHOUSE_URL"]) as warehouse:
        result = warehouse.execute(sql, params)
        return pd.DataFrame(result.fetchall(), columns=[column.name for column in result.description])


def style(chart):
    return (chart.properties(height=260)
            .configure_axis(gridColor="#ececec", domainColor="#cccccc", tickColor="#cccccc",
                            labelColor="#666666", titleColor="#666666", titleFontWeight="normal")
            .configure_view(stroke=None)
            .configure_legend(title=None, orient="top", labelColor="#666666"))


def rupees(amount):
    if amount >= 1e7:
        return f"₹{amount / 1e7:.2f} crore"
    return f"₹{amount / 1e5:.2f} lakh" if amount >= 1e5 else f"₹{amount:,.0f}"


st.html("<style>.block-container { padding-top: 2rem; }</style>")
st.title("Order pipeline")
st.caption("Made-up orders from a simulator. Times are in Indian time.")

if not query("SELECT to_regclass('marts.daily_store_sales') IS NOT NULL AS ready")["ready"][0]:
    st.info("The reports aren't built yet. Airflow builds them every 5 minutes, or you can start a run at "
            "http://localhost:8080.")
    st.stop()

stores = query("SELECT store_id, store_name FROM marts.dim_stores ORDER BY store_id")
left, right = st.columns(2)
period = left.selectbox("Period", [7, 14, 30], index=2, format_func=lambda days: f"Last {days} full days")
chosen = right.multiselect("Stores", stores["store_name"], default=list(stores["store_name"]))
store_ids = stores.loc[stores["store_name"].isin(chosen), "store_id"].tolist()
if not store_ids:
    st.info("Choose at least one store.")
    st.stop()
# Today is left out, because a part day looks like a fall in sales.
WHERE = """store_id = ANY(%s) AND order_date < (now() AT TIME ZONE 'Asia/Kolkata')::date
           AND order_date >= (now() AT TIME ZONE 'Asia/Kolkata')::date - %s"""
filters = (store_ids, period)

totals = query(f"""
    SELECT count(*) AS orders, coalesce(sum(revenue_inr), 0)::float AS revenue,
           coalesce(avg(revenue_inr) FILTER (WHERE revenue_inr > 0), 0)::float AS average_order,
           coalesce(avg((confirmed_at IS NOT NULL)::int), 0)::float AS paid,
           coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY minutes_to_deliver), 0)::float AS minutes
    FROM marts.fct_orders WHERE {WHERE}""", filters).iloc[0]
tiles = st.columns(5)
tiles[0].metric("Revenue", rupees(totals["revenue"]))
tiles[1].metric("Orders", f"{int(totals['orders']):,}")
tiles[2].metric("Average order", f"₹{totals['average_order']:,.0f}")
tiles[3].metric("Orders paid for", f"{totals['paid']:.1%}")
tiles[4].metric("Median delivery", f"{totals['minutes']:.1f} min")

left, right = st.columns(2)
daily = query(f"""SELECT order_date, store_name, revenue_inr::float AS revenue, orders
                  FROM marts.daily_store_sales WHERE {WHERE} ORDER BY order_date""", filters)
daily["order_date"] = pd.to_datetime(daily["order_date"])
# A store keeps its colour whichever stores are chosen.
store_colour = alt.Color("store_name:N", scale=alt.Scale(domain=list(stores["store_name"]), range=[BLUE, ORANGE]))
left.subheader("Revenue per day")
left.altair_chart(style(alt.Chart(daily).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=45)).encode(
    x=alt.X("order_date:T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
    y=alt.Y("revenue:Q", title="Rupees", axis=alt.Axis(format="~s")),
    color=store_colour,
    tooltip=[alt.Tooltip("order_date:T", title="Day", format="%d %b %Y"), alt.Tooltip("store_name", title="Store"),
             alt.Tooltip("revenue", title="Revenue (₹)", format=",.0f"), alt.Tooltip("orders", title="Orders")],
)), use_container_width=True)

hourly = query(f"""SELECT order_hour, store_name, percentile_cont(0.5) WITHIN GROUP (ORDER BY minutes_to_deliver) AS minutes,
                          count(minutes_to_deliver) AS deliveries
                   FROM marts.fct_orders JOIN marts.dim_stores USING (store_id) WHERE {WHERE}
                   GROUP BY order_hour, store_name ORDER BY order_hour""", filters)
right.subheader("Median delivery time by hour")
right.altair_chart(style(alt.Chart(hourly).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=45)).encode(
    x=alt.X("order_hour:Q", title="Hour the order was placed", axis=alt.Axis(grid=False, values=list(range(0, 24, 3)))),
    y=alt.Y("minutes:Q", title="Minutes"),
    color=store_colour,
    tooltip=[alt.Tooltip("order_hour", title="Hour"), alt.Tooltip("store_name", title="Store"),
             alt.Tooltip("minutes", title="Median minutes", format=".1f"), alt.Tooltip("deliveries", title="Deliveries")],
)), use_container_width=True)

left, right = st.columns(2)
products = query(f"""SELECT product_name, sum(line_total_inr)::float AS sales, sum(quantity)::int AS units
                     FROM marts.fct_order_items JOIN marts.fct_orders USING (order_id)
                     JOIN marts.dim_products USING (product_id)
                     WHERE revenue_inr > 0 AND {WHERE}
                     GROUP BY product_name ORDER BY sales DESC LIMIT 8""", filters)
left.subheader("Best-selling products")
left.altair_chart(style(alt.Chart(products).mark_bar(color=BLUE, cornerRadiusEnd=4, size=16).encode(
    x=alt.X("sales:Q", title="Rupees", axis=alt.Axis(format="~s")),
    y=alt.Y("product_name:N", title=None, sort="-x"),
    tooltip=[alt.Tooltip("product_name", title="Product"), alt.Tooltip("sales", title="Sales (₹)", format=",.0f"),
             alt.Tooltip("units", title="Units")],
)), use_container_width=True)

health = query("""SELECT coalesce(sum(added), 0)::int AS added, coalesce(sum(duplicates), 0)::int AS duplicates,
                         coalesce(sum(rejected), 0)::int AS rejected FROM raw.load_batches""").iloc[0]
newest = query("SELECT extract(epoch FROM now() - max(loaded_at))::int AS seconds FROM raw.order_events")["seconds"][0]
checks = query("""SELECT measure, in_shop::bigint AS "in shop", in_warehouse::bigint AS "in warehouse",
                         CASE WHEN in_shop = in_warehouse THEN '✓ match' ELSE '✗ differ' END AS result
                  FROM raw.reconciliations
                  WHERE up_to = (SELECT max(up_to) FROM raw.reconciliations) ORDER BY id""")
with right:
    st.subheader("Pipeline health")
    tiles = st.columns(4)
    tiles[0].metric("Events loaded", f"{health['added']:,}")
    tiles[1].metric("Copies ignored", f"{health['duplicates']:,}")
    tiles[2].metric("Rejected", f"{health['rejected']:,}")
    tiles[3].metric("Newest event", "none" if pd.isna(newest) else f"{int(newest):,}s ago")
    if checks.empty:
        st.caption("Airflow hasn't compared the shop with the warehouse yet.")
    else:
        st.dataframe(checks, hide_index=True, use_container_width=True)

with st.expander("Show the daily numbers"):
    st.dataframe(daily.assign(order_date=daily["order_date"].dt.date), hide_index=True, use_container_width=True)
