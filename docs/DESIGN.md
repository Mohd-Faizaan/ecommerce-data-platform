# Design decisions

## Why split batch and streaming?

An order has a stable identifier, a recorded amount and an outcome. Daily processing can wait for quality checks before building its reporting tables. A click is useful within seconds. Kafka decouples the simulator from Spark, and the Compose-managed streaming job can update the activity dashboard independently. Both paths run on synthetic data and share PostgreSQL to keep the demo small.

## Where can a bad row go?

Spark normalizes statuses, filters invalid amounts and writes Silver Parquet and staging rows. Great Expectations evaluates the logical date **after staging**. It checks distinct key counts, required fields, ranges and accepted categories. Failure blocks dbt for that run. Raw and staged data remain available for diagnosis. dbt checks uniqueness and relationships on the transformed data. A dbt build can publish some models before another test fails. There is no atomic release of the entire warehouse.

## What happens on a rerun?

The Silver date prefix is overwritten. JDBC appends to staging and PostgreSQL assigns `loaded_at`. dbt ranks versions by descending load time within an order ID or product and inventory date. A new random batch for the same date can change reported amounts. Historical duplicates still cost storage and can fail the GX checks. A production pipeline would keep immutable input batches, enforce idempotent writes and define retention policies.

## Why version products?

The [dbt snapshot](../dbt-projects/ecommerce_dbt/snapshots/products_snapshot.sql) tracks changes in price, name, category and brand. A product can have multiple rows. Joining on product ID alone would multiply sales. The fact table chooses the version effective on the order date and reports use the version key. The first version is extended back to 1900 to cover earlier orders. This assumes the earliest observed attributes for unknown history. Sales always use the amount on the order. The daily date grain cannot distinguish multiple changes within one day.

## Why a latest-row view?

Spark may publish counts of 4, 9 and 12 for the same event type and minute. Summing the log would give 25. [The view](../warehouse/bootstrap.sql) selects the newest update per minute and type, yielding 12. Spark uses event time, a two-minute watermark and separate MinIO checkpoints for the archive and metrics. Late data beyond the watermark can be dropped. The two sinks do not commit together. Customer counts are approximate and cannot be summed across groups.

## What makes the dashboards reproducible?

[Metabase provisioning](../dashboards/provision.py) creates a dedicated login with SELECT access to the marts and the live view. Default privileges preserve access when dbt replaces tables. The dashboard SQL reads only aggregate metrics and product details. H2 on a named volume suits one local installation. For a shared deployment, move Metabase metadata to a managed database, isolate credentials, limit access to customer attributes, replace the Docker socket integration and monitor freshness and failures.
