"""Generate local Compose settings once. Never replace an existing installation."""
from pathlib import Path
from secrets import token_hex


if __name__ == "__main__":
    target = Path(__file__).resolve().with_name(".env")
    if target.exists():
        print("Using existing .env")
    else:
        with target.open("x", encoding="utf-8") as config:
            config.write(f"""WAREHOUSE_POSTGRES_USER=warehouse_user
WAREHOUSE_POSTGRES_PASSWORD={token_hex(24)}
WAREHOUSE_POSTGRES_DB=ecommerce_warehouse
WAREHOUSE_POSTGRES_PORT=5434
AIRFLOW_POSTGRES_USER=airflow
AIRFLOW_POSTGRES_PASSWORD={token_hex(24)}
AIRFLOW_POSTGRES_DB=airflow
AIRFLOW_POSTGRES_PORT=5433
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD={token_hex(20)}
AIRFLOW_SECRET_KEY={token_hex(32)}
MINIO_ROOT_USER=minio_admin
MINIO_ROOT_PASSWORD={token_hex(16)}
MINIO_PORT=9000
MINIO_CONSOLE_PORT=9001
KAFKA_BROKER_PORT=9092
""")
        print("Generated .env for local use. Keep it private.")
