# Project summary and interview walkthrough

**Objective** — Give a store analyst two answers. How much did completed orders generate? What are visitors doing now? The first answer needs deduplicated order history. The second needs a recent count without waiting for a daily batch.

## A 60-second walkthrough

“I built a local e-commerce platform that combines daily files with a Kafka event stream. Airflow schedules the daily work. Spark cleans the records and writes Parquet to MinIO and staging rows to PostgreSQL. Great Expectations checks that day's orders and inventory before dbt builds a star schema. I track changes to product attributes with a Type 2 snapshot so yesterday's orders retain their historical context. For live activity, Spark groups clicks by event minute and type. A PostgreSQL view picks the latest update for each group. Metabase reads the results through a dedicated reporting account.”

## Demo sequence

1. Open [Order performance](http://127.0.0.1:3000/dashboard/1). Explain why 900 orders and 768 completed sales can both be correct. The average completed order is ₹31,356.12 in the captured run.
2. Open [Airflow](http://localhost:8080). Trace `generate_daily_data → load_to_minio → clean_with_spark → gx_validate → dbt_build`. Show the quality log and explain which downstream work stops when it fails.
3. Open [Clickstream activity](http://127.0.0.1:3000/dashboard/2#refresh=30). Watch the [automatic stream](../README.md#clickstream-activity) while the project is running. Compare the latest UTC minute and event totals before and after. Show why reading every update from the log would count events more than once.
4. Finish with the [architecture](../README.md#how-data-moves) and [design tradeoffs](DESIGN.md).

## Evidence from the local run

| Check | Observed result |
| --- | --- |
| Quality gate | Orders and inventory passed for 2026-12-22. Airflow recorded `gx_validate` as successful. |
| dbt build | 4 views, 4 tables, 1 snapshot and 17 tests passed |
| Warehouse | 900 orders across 6 dates, 527 paying customers, 203 product versions |
| Stream test | 120 new events across 2 minutes, 8 purchase events. The status changed from Idle to Active and back to Idle. |
| Reporting | All 15 questions returned results after a dbt rebuild |

These figures describe one synthetic run. The generators use random inputs and totals change over time.

## Questions to prepare for

- **What did a test catch?** Repeated JDBC loads duplicated order IDs. A dbt uniqueness test exposed this. Ranking by load timestamp restores one current row per order.
- **Why use both GX and dbt?** GX examines incoming daily slices. dbt checks model keys and relationships after transformation.
- **What would you change for production?** Start with replayable inputs and idempotent loads, then secure service credentials and isolate orchestration from the host Docker socket. Add stream lag monitoring, retention and recovery tests before scaling.
