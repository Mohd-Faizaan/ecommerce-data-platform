"""Each row spans 24 Metabase grid columns. Queries use the warehouse's reporting layer."""

ORDERS = " FROM marts.fact_orders"
COMPLETED = ORDERS + " WHERE order_status = 'COMPLETED'"
LIVE = """ FROM live.event_counts_per_minute
 WHERE window_start > (SELECT max(window_start) FROM live.event_counts_per_minute)
                      - interval '30 minutes'"""


def tile(title, sql, display="scalar", dimension=None, metric=None, color="#147D75"):
    settings = {}
    if dimension:
        settings = {"graph.dimensions": [dimension], "graph.metrics": [metric],
                    "graph.colors": [color], "graph.show_values": True}
    return title, sql, display, settings


REPORTS = {
    "Order performance": (
        "All loaded dates • Sales and average order value include completed orders only. Amounts in INR.",
        [
            [tile("Completed sales (INR)", "SELECT round(sum(total_amount::numeric),2) AS sales" + COMPLETED),
             tile("Orders placed", "SELECT count(*) AS orders" + ORDERS),
             tile("Average completed order (INR)", "SELECT round(avg(total_amount::numeric),2) AS average_order" + COMPLETED),
             tile("Paying customers", "SELECT count(DISTINCT customer_id) AS customers" + COMPLETED)],
            [tile("Sales by order date (INR)", """SELECT to_char(order_date, 'DD Mon YY') AS day,
                  round(sum(total_amount::numeric),2) AS sales""" + COMPLETED + " GROUP BY order_date ORDER BY order_date",
                  "bar", "day", "sales"),
             tile("Order outcomes", "SELECT order_status AS status, count(*) AS orders" + ORDERS +
                  " GROUP BY 1 ORDER BY 2 DESC", "pie")],
            [tile("Sales by category (INR)", """SELECT coalesce(p.category,'Unknown') AS category,
                  round(sum(o.total_amount::numeric),2) AS sales FROM marts.fact_orders o
                  LEFT JOIN marts.dim_products p USING (product_key)
                  WHERE o.order_status='COMPLETED' GROUP BY 1 ORDER BY 2 DESC""",
                  "row", "category", "sales", "#5367CC"),
             tile("Top products by sales (INR)", """SELECT p.product_name AS product, sum(o.quantity) AS units,
                  round(sum(o.total_amount::numeric),2) AS sales FROM marts.fact_orders o
                  JOIN marts.dim_products p USING (product_key)
                  WHERE o.order_status='COMPLETED' GROUP BY p.product_id,1 ORDER BY 3 DESC,1 LIMIT 5""", "table")]
        ]),
    "Clickstream activity": (
        "Last 30 minutes ending at the latest recorded event minute (UTC). A paused stream retains its last results.",
        [
            [tile("Latest event minute (UTC)", "SELECT to_char(max(window_start),'DD Mon YYYY HH24:MI')" + LIVE),
             tile("Stream status", """SELECT CASE WHEN max(updated_at) >=
                  (now() AT TIME ZONE 'UTC') - interval '2 minutes' THEN 'Active' ELSE 'Idle' END""" + LIVE),
             tile("Events", "SELECT coalesce(sum(event_count),0) AS events" + LIVE),
             tile("Purchase events", "SELECT coalesce(sum(event_count) FILTER (WHERE event_type='purchase'),0)" + LIVE)],
            [tile("Events by minute (UTC)", "SELECT to_char(window_start,'HH24:MI') AS minute, sum(event_count) AS events" +
                  LIVE + " GROUP BY window_start ORDER BY window_start", "bar", "minute", "events"),
             tile("Event mix", "SELECT event_type, sum(event_count) AS events" + LIVE +
                  " GROUP BY 1 ORDER BY 2 DESC", "row", "event_type", "events", "#5367CC")],
            [tile("Latest windows • Unique customers are estimates per event type",
                  """SELECT window_start AS minute_utc, event_type, event_count AS events,
                  unique_customers AS estimated_customers, updated_at AS refreshed_utc""" +
                  LIVE + " ORDER BY window_start DESC, event_count DESC, event_type LIMIT 30", "table")]
        ])
}
