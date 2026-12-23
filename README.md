# E-commerce data platform

Follow a synthetic order from a CSV file to a sales dashboard, or watch Kafka events turn into minute-by-minute shopping activity. Everything runs locally with Docker Compose and Python. The two paths share a PostgreSQL warehouse and have different refresh schedules.

**[Order performance](http://127.0.0.1:3000/dashboard/1)** · **[Clickstream activity](http://127.0.0.1:3000/dashboard/2#refresh=30)** · [First installation](docs/SETUP.md) · [Design decisions](docs/DESIGN.md) · [Interview walkthrough](docs/PROJECT_SUMMARY.md)

## Open the existing demo

Start Docker Desktop. In PowerShell, from the repository root, run these commands if the services are stopped.

```powershell
docker compose up -d
docker compose ps
```

Open [Metabase](http://127.0.0.1:3000) and sign in with `admin@ecommerce.local`. The setup script generated a password on this computer. To display it privately, run `Get-Content dashboards\.admin-password`. Keep that file out of Git. The dashboard links above use the IDs assigned on the original installation. On another installation use the links printed by `python dashboards/provision.py`.

| Service | What to look for |
| --- | --- |
| [Airflow](http://localhost:8080) | The five tasks in `ecommerce_batch_pipeline` and their run history |
| [MinIO](http://localhost:9001) | Original CSV files, Silver Parquet files and streaming checkpoints under `raw-data` |
| [Spark](http://localhost:8081) | Standalone master and worker status. Local submissions run inside the master container. |
| PostgreSQL on `localhost:5434` | `ecommerce_warehouse`, separate from Airflow's metadata database on 5433 |

## How data moves

![Daily orders and streaming events through Spark, PostgreSQL and Metabase](docs/case-platform.png)

```mermaid
flowchart LR
    subgraph Daily["Daily batch · Airflow"]
        A[Order and inventory CSVs] --> B[(MinIO Bronze)]
        B --> C[Spark cleaning]
        C --> D[(MinIO Silver)]
        C --> E[(Postgres staging)]
        E --> F{GX checks pass?}
        F -->|Yes| G[dbt build and tests]
        F -->|No| H[Block dbt]
    end
    R[Customers and products] -->|Manual reference load| E
    G --> I[(marts)]
    I --> J[Order performance]
    subgraph Events["Automatic stream · Docker Compose"]
        K[Click simulator] --> L[Kafka]
        L --> M[Spark Structured Streaming]
        M --> N[(MinIO event archive)]
        M --> O[(Postgres update log)]
        O --> P[Latest count per minute and type]
    end
    P --> Q[Clickstream activity]
    classDef report fill:#d2f5ed,stroke:#147d75,color:#103e39
    class J,Q report
```

### Order performance

The [batch DAG](airflow/dags/ecommerce_batch_pipeline.py) generates 150 orders and 200 inventory records per logical day. [Great Expectations](great-expectations/run_staging_checks.py) checks both slices before [dbt](dbt-projects/ecommerce_dbt/models) builds the reporting tables. A product version key links each order to the product details effective that day.

**Orders placed** includes every status. Sales, paying customers, units sold and average order value use completed orders only. The generator simulates an Indian store, so the dashboard treats amounts as INR. The chart shows loaded dates only. In the example, 768 of 900 orders were completed, generating ₹24,081,498.28.

![Order performance in Metabase showing completed sales, outcomes, category totals and top products](docs/orders.png)

### Clickstream activity

The [streaming job](spark-jobs/streaming/clickstream_stream.py) updates counts every ten seconds. The [dashboard link](http://127.0.0.1:3000/dashboard/2#refresh=30) requests a refresh every 30 seconds. It shows the latest 30 event minutes, including the most recent minute. After two minutes without a warehouse update the status becomes **Idle** and the last data stays visible. All times are UTC.

![Metabase showing 120 events across two windows during the synthetic stream test](docs/clickstream.png)

Starting this Compose project launches both `spark-streaming` and `kafka-producer`. The simulator waits for the two Spark queries, then sends a synthetic event about every 1–3 seconds. Allow a minute or two for startup, longer on the first Maven download. Open the dashboard link above to see updates. No extra terminals are needed.

In Docker Desktop, use **Start** or **Stop** on the **ecommerce-data-platform** group. Opening Docker Desktop or starting another project does not launch a stopped stream. If this project is already running, it keeps generating events until you stop it.

```powershell
# Check the two services
docker compose ps spark-streaming kafka-producer
docker compose logs --tail 10 spark-streaming kafka-producer

# Pause just the stream or resume it while the rest of the project runs
docker compose stop kafka-producer spark-streaming
docker compose start spark-streaming kafka-producer

# Stop the whole project when you finish
docker compose stop
```

Avoid launching a second consumer on the same MinIO checkpoints. If Spark exits, inspect its logs, resolve the error and restart the streaming pair. The producer checks readiness every five events and pauses if the consumer is unavailable. Docker restart policies are disabled for both services.

Purchase events are simulated independently of orders. They cannot be reconciled to sales. Estimated unique customers apply to a single event type and minute and can overestimate small counts.

## Verify the installation

```powershell
docker compose exec -T dbt dbt test --profiles-dir /usr/app/profiles
python dashboards/provision.py
```

The second command checks every saved chart through Metabase. It creates missing dashboards and leaves populated dashboards intact. See [report definitions](dashboards/reports.py) for the SQL. To pause the stack while retaining containers and data, run `docker compose stop`.

This is a local learning environment. It uses simulated records, development credentials, a Docker socket mount for Airflow and an embedded Metabase database on a named volume. Keep the services on a trusted machine. See [setup and recovery](docs/SETUP.md) before recreating containers.
