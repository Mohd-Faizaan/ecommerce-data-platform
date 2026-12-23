import pandas as pd
from sqlalchemy import URL, create_engine
from dotenv import load_dotenv
from pathlib import Path
import os
from minio import Minio
import io

load_dotenv(Path(__file__).resolve().parents[2] / ".env")
client = Minio(
    "localhost:" + os.environ["MINIO_PORT"],
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False
)

engine = create_engine(URL.create(
    "postgresql+psycopg2", host="localhost", port=int(os.environ["WAREHOUSE_POSTGRES_PORT"]),
    username=os.environ["WAREHOUSE_POSTGRES_USER"],
    password=os.environ["WAREHOUSE_POSTGRES_PASSWORD"],
    database=os.environ["WAREHOUSE_POSTGRES_DB"],
))

def load_reference_table(object_name, table_name):
    response = client.get_object("raw-data", f"reference/{object_name}")
    df = pd.read_csv(io.BytesIO(response.read()))
    df.to_sql(table_name, engine, schema="staging", if_exists="replace", index=False)
    print(f"Loaded {len(df)} rows into staging.{table_name}")

if __name__ == "__main__":
    load_reference_table("customers.csv", "customers")
    load_reference_table("products.csv", "products")
