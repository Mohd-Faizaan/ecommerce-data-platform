import argparse
import os
import sys
from datetime import datetime
from urllib.parse import quote_plus

import great_expectations as gx


def connection_string() -> str:
    return "postgresql+psycopg2://{user}:{pw}@{host}:{port}/{db}".format(
        user=quote_plus(os.environ["GX_PG_USER"]),
        pw=quote_plus(os.environ["GX_PG_PASSWORD"]),
        host=os.environ["GX_PG_HOST"],
        port=os.environ.get("GX_PG_PORT", "5432"),
        db=os.environ["GX_PG_DB"],
    )


def orders_expectations():
    e = gx.expectations
    not_null = ["order_id", "customer_id", "product_id", "order_date",
                "order_status", "quantity", "unit_price", "total_amount"]
    return [
        # the day's slice must exist and look like roughly one day of orders
        e.ExpectColumnUniqueValueCountToBeBetween(column="order_id", min_value=100, max_value=200),
        *[e.ExpectColumnValuesToNotBeNull(column=c) for c in not_null],
        e.ExpectColumnValuesToMatchRegex(column="order_id", regex=r"^\d{8}-\d{5}$"),
        e.ExpectColumnValuesToBeBetween(column="customer_id", min_value=1, max_value=1000),
        e.ExpectColumnValuesToBeBetween(column="product_id", min_value=1, max_value=200),
        e.ExpectColumnValuesToBeBetween(column="quantity", min_value=1, max_value=100),
        e.ExpectColumnValuesToBeBetween(column="unit_price", min_value=0, strict_min=True),
        e.ExpectColumnValuesToBeBetween(column="total_amount", min_value=0, strict_min=True),
        e.ExpectColumnValuesToBeInSet(
            column="order_status", value_set=["COMPLETED", "CANCELLED", "RETURNED"]
        ),
    ]


def inventory_expectations():
    e = gx.expectations
    not_null = ["product_id", "snapshot_date", "stock_quantity", "warehouse_location"]
    return [
        e.ExpectColumnUniqueValueCountToBeBetween(column="product_id", min_value=150, max_value=200),
        *[e.ExpectColumnValuesToNotBeNull(column=c) for c in not_null],
        e.ExpectColumnValuesToBeBetween(column="product_id", min_value=1, max_value=200),
        e.ExpectColumnValuesToBeBetween(column="stock_quantity", min_value=0, max_value=100000),
        e.ExpectColumnValuesToBeInSet(
            column="warehouse_location",
            value_set=["Mumbai", "Pune", "Bangalore", "Delhi", "Chennai"],
        ),
    ]


def run_checks(context, data_source, name, query, expectations):
    asset = data_source.add_query_asset(name=f"{name}_slice", query=query)
    batch_definition = asset.add_batch_definition_whole_table(f"{name}_batch")
    suite = context.suites.add(gx.ExpectationSuite(name=f"{name}_suite"))
    for expectation in expectations:
        suite.add_expectation(expectation)
    validation = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"{name}_validation", data=batch_definition, suite=suite)
    )
    return validation.run()


def summarize(label, result) -> bool:
    payload = result.to_json_dict()
    stats = payload.get("statistics", {})
    ok = bool(payload.get("success"))
    print(
        f"\n=== {label}: {'PASSED' if ok else 'FAILED'} "
        f"({stats.get('successful_expectations')}/{stats.get('evaluated_expectations')} expectations) ==="
    )
    for r in payload.get("results", []):
        if not r.get("success"):
            cfg = r.get("expectation_config", {})
            kwargs = {k: v for k, v in cfg.get("kwargs", {}).items() if k != "batch_id"}
            res = r.get("result", {})
            print(f"  FAILED {cfg.get('type')} {kwargs}")
            print(
                f"         unexpected_count={res.get('unexpected_count')}, "
                f"observed_value={res.get('observed_value')}, "
                f"examples={res.get('partial_unexpected_list')}"
            )
    return ok


def main():
    parser = argparse.ArgumentParser(description="Validate one day of staging data.")
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()
    run_date = datetime.strptime(args.date, "%Y-%m-%d").strftime("%Y-%m-%d")

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_postgres(
        name="warehouse", connection_string=connection_string()
    )

    outcomes = [
        (
            "staging.orders",
            summarize(
                "staging.orders for " + run_date,
                run_checks(
                    context, data_source, "orders",
                    f"SELECT * FROM staging.orders WHERE order_date = DATE '{run_date}'",
                    orders_expectations(),
                ),
            ),
        ),
        (
            "staging.inventory",
            summarize(
                "staging.inventory for " + run_date,
                run_checks(
                    context, data_source, "inventory",
                    f"SELECT * FROM staging.inventory WHERE snapshot_date = DATE '{run_date}'",
                    inventory_expectations(),
                ),
            ),
        ),
    ]

    failed = [name for name, ok in outcomes if not ok]
    if failed:
        print(f"\nDATA QUALITY GATE FAILED for: {', '.join(failed)}")
        sys.exit(1)
    print("\nData quality gate passed: all expectations met.")


if __name__ == "__main__":
    main()