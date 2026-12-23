# First installation on Windows

Use this only for a fresh checkout and empty Docker volumes. For the existing installation follow the [README](../README.md). These PowerShell commands assume Docker Desktop with Linux containers, Python 3.12 and the repository root as the working directory. The original machine has 16 GB RAM. Allow time for Docker images and Maven packages to download.

## 1. Prepare the environment

```powershell
python setup_local.py
python -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose config --quiet
docker compose up -d --build warehouse-postgres airflow-postgres minio kafka spark-master spark-worker dbt gx
docker compose ps
```

`setup_local.py` creates a private .env with random passwords on first use. Keep it with your local installation. Existing settings are preserved. `-d` leaves services running. `--build` builds the project images, and Compose starts ZooKeeper as a Kafka dependency. Use only synthetic data and keep these ports private.

## 2. Initialize storage and Airflow

Wait until both databases accept connections and MinIO responds on port 9000. The SQL creates schemas, batch tables with load timestamps, and the streaming log and view. `-T` lets PowerShell send SQL through standard input.

```powershell
Get-Content warehouse/bootstrap.sql -Raw | docker compose exec -T warehouse-postgres psql -X -v ON_ERROR_STOP=1 -U warehouse_user -d ecommerce_warehouse
docker compose exec -T kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic clickstream-events --partitions 1 --replication-factor 1
docker compose build airflow-webserver airflow-scheduler
docker compose run --rm airflow-webserver airflow db migrate
docker compose run --rm airflow-webserver airflow users create --role Admin --username admin --firstname Local --lastname Admin --email admin@example.com
docker compose up -d airflow-webserver airflow-scheduler
```

Choose a local Airflow password at the prompt. Save it privately. Check [MinIO](http://localhost:9001) for the `raw-data` bucket and create it if missing. The Compose file requests this bucket automatically.

## 3. Load the reference files once

The repository includes synthetic customer and product CSVs. If either is absent on a new installation, first run `.\venv\Scripts\python.exe data-generator/generate_master_data.py`. Regeneration replaces both files.

```powershell
docker compose exec -T -w /opt/airflow/project airflow-scheduler python ingestion/batch-loader/load_to_minio.py --reference-only
.\venv\Scripts\python.exe ingestion/batch-loader/load_reference_to_postgres.py
```

The upload runs inside Docker where `minio` resolves. The second script runs on Windows and reaches PostgreSQL on 5434. Its replace mode is for initial setup. After dbt creates dependent views, use transactional updates for reference changes instead of dropping source tables.

## 4. Run a batch

Open [Airflow](http://localhost:8080) and enable `ecommerce_batch_pipeline`. Let the first scheduled run finish. If no run starts, trigger it once from the UI. Inspect the five tasks in Grid view. A manual run generates new random data, even for a previously loaded logical date.

```powershell
docker compose exec -T airflow-scheduler airflow dags list-runs -d ecommerce_batch_pipeline
docker compose exec -T dbt dbt test --profiles-dir /usr/app/profiles
```

Expect a successful run and 17 passing tests. If the quality gate fails, inspect the failing expectations and affected staging rows. To check a specific loaded day, substitute its logical date below.

```powershell
docker compose exec -T gx python run_staging_checks.py --date 2026-12-22
```

## 5. Provision the dashboards

```powershell
docker compose up -d --build metabase spark-streaming kafka-producer
python dashboards/provision.py
Get-Content dashboards\.admin-password
```

Open the printed URLs. The user is `admin@ecommerce.local`. The script waits for Metabase, sets up the first local administrator, creates a reporting role and saves 15 questions on two dashboards. Reruns query existing panels without replacing edits. Keep `dashboards/.admin-password` private and backed up securely. The Metabase volume stores the dashboards and warehouse connection. The [streaming pair](../README.md#clickstream-activity) starts automatically with the project.

## Recovery notes

- **Docker connection error** — Start Docker Desktop and wait for `docker compose ps` to respond. If the Airflow Spark task fails, check `docker compose exec airflow-scheduler docker version` and the mounted Docker socket.
- **Empty activity dashboard** — Check `docker compose logs --tail 20 spark-streaming kafka-producer`. Spark waits for MinIO, the warehouse view and Kafka. Check the `raw-data` bucket and bootstrap SQL if startup stalls. On first use Spark reads available records from the earliest offset. Subsequent starts use MinIO checkpoints.
- **Restarting** — Use `docker compose stop` and `docker compose start`. Kafka and ZooKeeper have no dedicated data volumes. Recreating them can invalidate saved Spark offsets. Preserve checkpoints and investigate offset errors before replaying data.
- **Missing dashboards** — Check `docker compose logs --tail 30 metabase`. Use the existing Metabase volume and original password file together. Never use `docker compose down -v` to troubleshoot. It deletes the named databases and object storage.
