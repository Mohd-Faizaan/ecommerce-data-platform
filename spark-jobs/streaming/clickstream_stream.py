import argparse
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import urlopen

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

KAFKA_BOOTSTRAP = "kafka:29092"
TOPIC = "clickstream-events"
PG_URL = "jdbc:postgresql://warehouse-postgres:5432/" + os.environ["WAREHOUSE_POSTGRES_DB"]
PG_USER = os.environ["WAREHOUSE_POSTGRES_USER"]
PG_PASSWORD = os.environ["WAREHOUSE_POSTGRES_PASSWORD"]

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("customer_id", IntegerType()),
    StructField("event_type", StringType()),
    StructField("page_url", StringType()),
    StructField("device", StringType()),
    StructField("timestamp", StringType()),
])


def get_spark():
    return (
        SparkSession.builder.appName("ClickstreamStreaming")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def wait_for_services(spark):
    """Use the same JVM clients as Spark, including on Docker Desktop group starts."""
    jvm = spark.sparkContext._jvm
    kafka = jvm.org.apache.kafka.clients.admin
    properties = jvm.java.util.Properties()
    properties.setProperty("bootstrap.servers", KAFKA_BOOTSTRAP)
    properties.setProperty("default.api.timeout.ms", "10000")
    properties.setProperty("request.timeout.ms", "5000")
    while True:
        try:
            service = "MinIO"
            with urlopen("http://minio:9000/minio/health/ready", timeout=5):
                pass
            service = "Postgres live schema (see warehouse/bootstrap.sql)"
            connection = jvm.org.postgresql.Driver().connect(
                PG_URL + "?connectTimeout=5", jdbc_properties(jvm))
            try:
                connection.createStatement().execute("SELECT 1 FROM live.event_counts_per_minute LIMIT 0")
            finally:
                connection.close()
            service = "Kafka"
            admin = kafka.AdminClient.create(properties)
            try:
                if TOPIC not in admin.listTopics().names().get():
                    optional = jvm.java.util.Optional
                    topic = kafka.NewTopic(TOPIC, optional.of(1), optional.empty())
                    admin.createTopics(jvm.java.util.Collections.singletonList(topic)).all().get()
            finally:
                admin.close()
            return
        except Exception as error:
            print(f"Waiting for {service}: {str(error)[:250]}")
            time.sleep(5)


def jdbc_properties(jvm):
    properties = jvm.java.util.Properties()
    properties.setProperty("user", PG_USER)
    properties.setProperty("password", PG_PASSWORD)
    return properties


class Readiness(BaseHTTPRequestHandler):
    def do_GET(self):
        ready = self.path == "/ready" and all(q.isActive for q in self.server.queries)
        self.send_response(200 if ready else 503)
        self.end_headers()

    def log_message(self, *args):
        pass


def write_metrics_to_postgres(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    out = (
        batch_df.select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_type",
            "event_count",
            "unique_customers",
        ).withColumn("updated_at", F.current_timestamp())
    )
    (
        out.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", "live.event_counts_log")
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    print(f"batch {batch_id}: wrote updated windows to live.event_counts_log")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, help="Stop after a bounded demo (default: run continuously)")
    args = parser.parse_args()
    if args.seconds is not None and args.seconds < 1:
        parser.error("--seconds must be positive")
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")
    wait_for_services(spark)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    events = (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp(F.col("timestamp")))
    )

    # Query 1: raw events to the data lake (Bronze)
    bronze_query = (
        events.withColumn("event_date", F.to_date("event_time"))
        .writeStream.format("parquet")
        .option("path", "s3a://raw-data/clickstream/")
        .option("checkpointLocation", "s3a://raw-data/_checkpoints/clickstream_raw/")
        .partitionBy("event_date")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # Query 2: live windowed metrics to Postgres
    metrics = (
        events.withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "1 minute"), "event_type")
        .agg(
            F.count("*").alias("event_count"),
            F.approx_count_distinct("customer_id").alias("unique_customers"),
        )
    )

    metrics_query = (
        metrics.writeStream.outputMode("update")
        .foreachBatch(write_metrics_to_postgres)
        .option("checkpointLocation", "s3a://raw-data/_checkpoints/clickstream_metrics/")
        .trigger(processingTime="10 seconds")
        .start()
    )

    server = HTTPServer(("0.0.0.0", 8085), Readiness)
    server.queries = [bronze_query, metrics_query]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print("Clickstream queries ready.")
    try:
        spark.streams.awaitAnyTermination(args.seconds)
    finally:
        server.shutdown()
        server.server_close()
        for query in spark.streams.active:
            query.stop()
        spark.stop()
