from __future__ import annotations
import os
import urllib.error
import urllib.parse
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

RAW_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("scenario", StringType(), False),
        StructField("control_mode", StringType(), False),
        StructField("seed", IntegerType(), False),
        StructField("sim_time", IntegerType(), False),
        StructField("produced_at_ms", LongType(), False),
        StructField("junction_id", StringType(), False),
        StructField("active_program", StringType(), False),
        StructField("vehicle_count", IntegerType(), False),
        StructField("queue_length", IntegerType(), False),
        StructField("avg_speed", DoubleType(), False),
        StructField("waiting_time", DoubleType(), False),
        StructField("occupancy", DoubleType(), False),
        StructField("dir1_queue", IntegerType(), False),
        StructField("dir2_queue", IntegerType(), False),
        StructField("dir1_waiting_time", DoubleType(), False),
        StructField("dir2_waiting_time", DoubleType(), False),
    ]
)

OUTPUT_COLUMNS = [
    "run_id",
    "scenario",
    "control_mode",
    "seed",
    "junction_id",
    "window_start_sim_time",
    "window_end_sim_time",
    "active_program",
    "avg_vehicle_count",
    "avg_queue_length",
    "max_queue_length",
    "avg_speed",
    "avg_waiting_time",
    "avg_occupancy",
    "avg_dir1_queue",
    "avg_dir2_queue",
    "avg_dir1_waiting_time",
    "avg_dir2_waiting_time",
    "sample_count",
    "latest_produced_at_ms",
]


def write_to_clickhouse(
    json_rows: list[str],
    host: str,
    port: str,
    database: str,
    user: str,
    password: str,
) -> None:
    """Insert completed window metrics into ClickHouse via HTTP JSONEachRow."""
    query = urllib.parse.quote("INSERT INTO junction_metrics FORMAT JSONEachRow")
    url = f"http://{host}:{port}/?database={database}&query={query}"
    payload = ("\n".join(json_rows) + "\n").encode("utf-8")

    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "X-ClickHouse-User": user,
            "X-ClickHouse-Key": password,
        },
    )

    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                raise RuntimeError(f"ClickHouse returned HTTP {resp.status}")
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"ClickHouse HTTP {exc.code}: {err_body}") from exc


def main() -> None:
    KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "traffic.raw")
    TOPIC_METRICS = os.getenv("KAFKA_TOPIC_METRICS", "traffic.metrics")

    CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    CH_PORT = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")
    CH_USER = os.getenv("CLICKHOUSE_USER", "traffic_user")
    CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "traffic_password")

    WINDOW_SECONDS = int(os.getenv("SPARK_WINDOW_SECONDS", "10"))
    TRIGGER_SECONDS = int(os.getenv("SPARK_TRIGGER_SECONDS", "1"))
    STARTING_OFFSETS = os.getenv("SPARK_STARTING_OFFSETS", "latest")

    spark = (
        SparkSession.builder.appName("AdaptiveTrafficSparkProcessor")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(
        f"[INFO] Starting Spark Structured Streaming | {TOPIC_RAW} -> {TOPIC_METRICS} + ClickHouse"
    )
    print(
        f"[INFO] window={WINDOW_SECONDS}s (sim_time) | trigger={TRIGGER_SECONDS}s | offsets={STARTING_OFFSETS}"
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("d")
        )
        .select("d.*")
        .filter(F.col("junction_id").isNotNull())
    )

    # Deterministic tumbling windows on sim_time: 1..10 -> [0, 10], 11..20 -> [10, 20], ...
    windowed = parsed.withColumn(
        "window_bucket", F.floor((F.col("sim_time") - F.lit(1)) / F.lit(WINDOW_SECONDS))
    ).withColumn(
        "window_start_sim_time", (F.col("window_bucket") * F.lit(WINDOW_SECONDS)).cast("int")
    ).withColumn(
        "window_end_sim_time",
        ((F.col("window_bucket") + F.lit(1)) * F.lit(WINDOW_SECONDS)).cast("int"),
    )

    aggregated = windowed.groupBy(
        "run_id",
        "scenario",
        "control_mode",
        "seed",
        "junction_id",
        "window_start_sim_time",
        "window_end_sim_time",
    ).agg(
        F.max(F.struct(F.col("sim_time"), F.col("active_program")))
        .getField("active_program")
        .alias("active_program"),
        F.round(F.avg("vehicle_count"), 2).alias("avg_vehicle_count"),
        F.round(F.avg("queue_length"), 2).alias("avg_queue_length"),
        F.max("queue_length").cast("int").alias("max_queue_length"),
        F.round(F.avg("avg_speed"), 2).alias("avg_speed"),
        F.round(F.avg("waiting_time"), 2).alias("avg_waiting_time"),
        F.round(F.avg("occupancy"), 4).alias("avg_occupancy"),
        F.round(F.avg("dir1_queue"), 2).alias("avg_dir1_queue"),
        F.round(F.avg("dir2_queue"), 2).alias("avg_dir2_queue"),
        F.round(F.avg("dir1_waiting_time"), 2).alias("avg_dir1_waiting_time"),
        F.round(F.avg("dir2_waiting_time"), 2).alias("avg_dir2_waiting_time"),
        F.count("*").cast("int").alias("sample_count"),
        F.max("produced_at_ms").cast("long").alias("latest_produced_at_ms"),
    )

    def process_batch(batch_df, batch_id: int) -> None:
        completed = (
            batch_df.filter(F.col("sample_count") == WINDOW_SECONDS)
            .select(*OUTPUT_COLUMNS)
            .persist()
        )
        try:
            rows = completed.toJSON().collect()
            if not rows:
                return

            (
                completed.select(
                    F.col("junction_id").cast("string").alias("key"),
                    F.to_json(F.struct(*OUTPUT_COLUMNS)).alias("value"),
                )
                .write.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("topic", TOPIC_METRICS)
                .save()
            )

            write_to_clickhouse(rows, CH_HOST, CH_PORT, CH_DB, CH_USER, CH_PASSWORD)
            print(
                f"[INFO] batch={batch_id} | published {len(rows)} window metrics "
                f"-> {TOPIC_METRICS} + ClickHouse"
            )
        finally:
            completed.unpersist()

    query = (
        aggregated.writeStream.outputMode("update")
        .foreachBatch(process_batch)
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .option("checkpointLocation", "/tmp/spark-checkpoint/traffic_metrics")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()