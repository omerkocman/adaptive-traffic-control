import os
from pathlib import Path
import shutil

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType
import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent.parent
THRESHOLDS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "thresholds.yaml"
CHECKPOINT_DIR = Path("/tmp/spark-checkpoints/windowed_metrics")


def load_streaming_settings(config_path: Path = THRESHOLDS_CONFIG_PATH) -> dict:
    if not config_path.exists():
        raise FileNotFoundError(f"Thresholds config not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as file_handle:
        config = yaml.safe_load(file_handle)

    streaming_cfg = config["streaming"]
    return {
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "topic_raw_telemetry": os.getenv("TOPIC_RAW_TELEMETRY", "traffic.raw.telemetry"),
        "topic_windowed_metrics": os.getenv("TOPIC_WINDOWED_METRICS", "traffic.metrics.windowed"),
        "shuffle_partitions": int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "3")),
        "window_seconds": int(streaming_cfg["window_seconds"]),
        "watermark_seconds": int(streaming_cfg["watermark_seconds"]),
        "trigger_seconds": int(streaming_cfg["trigger_seconds"]),
    }


def get_telemetry_schema() -> StructType:
    return StructType([
        StructField("event_ts_ms", LongType(), True),
        StructField("sim_time", DoubleType(), True),
        StructField("loop_cycle", IntegerType(), True),
        StructField("scenario", StringType(), True),
        StructField("seed", IntegerType(), True),
        StructField("control_mode", StringType(), True),
        StructField("junction_code", StringType(), True),
        StructField("tl_id", StringType(), True),
        StructField("active_plan", StringType(), True),
        StructField("queue_length", IntegerType(), True),
        StructField("main_queue_length", IntegerType(), True),
        StructField("side_queue_length", IntegerType(), True),
        StructField("avg_waiting_time", DoubleType(), True),
        StructField("avg_speed", DoubleType(), True),
        StructField("lane_occupancy", DoubleType(), True),
        StructField("vehicle_count", IntegerType(), True),
        StructField("arrived_vehicles", IntegerType(), True),
        StructField("running_vehicles", IntegerType(), True),
    ])


def build_spark_session(shuffle_partitions: int) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("AdaptiveTrafficWindowedAnalytics")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def build_windowed_metrics(
    raw_stream: DataFrame,
    schema: StructType,
    window_seconds: int,
    watermark_seconds: int,
) -> DataFrame:
    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), schema).alias("data"))
        .select("data.*")
        .filter(F.col("junction_code").isNotNull() & F.col("event_ts_ms").isNotNull())
        .withColumn("event_time", (F.col("event_ts_ms") / 1000.0).cast("timestamp"))
    )

    window_duration = f"{window_seconds} seconds"
    watermark_delay = f"{watermark_seconds} seconds"

    aggregated = (
        parsed
        .withWatermark("event_time", watermark_delay)
        .groupBy(
            F.window(F.col("event_time"), window_duration).alias("time_window"),
            F.col("junction_code"),
            F.col("tl_id"),
            F.col("scenario"),
            F.col("seed"),
            F.col("control_mode"),
        )
        .agg(
            F.last("active_plan").alias("active_plan"),
            F.max("sim_time").alias("sim_time"),
            F.max("loop_cycle").alias("loop_cycle"),
            F.round(F.avg("queue_length"), 2).alias("avg_queue_length"),
            F.max("queue_length").alias("max_queue_length"),
            F.round(F.avg("main_queue_length"), 2).alias("avg_main_queue"),
            F.round(F.avg("side_queue_length"), 2).alias("avg_side_queue"),
            F.round(F.avg("avg_waiting_time"), 2).alias("avg_waiting_time"),
            F.round(F.avg("avg_speed"), 2).alias("avg_speed"),
            F.round(F.avg("lane_occupancy"), 2).alias("avg_lane_occupancy"),
            F.round(F.avg("vehicle_count"), 2).alias("avg_vehicle_count"),
            F.sum("arrived_vehicles").alias("total_arrived"),
            F.count("*").alias("records_in_window"),
            F.max("event_ts_ms").alias("source_event_ts_ms"),
        )
        .withColumn("window_start", F.date_format(F.col("time_window.start"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .withColumn("window_end", F.date_format(F.col("time_window.end"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .withColumn("records_per_second", F.round(F.col("records_in_window") / F.lit(float(window_seconds)), 2))
        .withColumn("processed_ts_ms", F.unix_millis(F.current_timestamp()))
        .drop("time_window")
    )

    return aggregated.select(
        F.col("junction_code").alias("key"),
        F.to_json(F.struct(*aggregated.columns)).alias("value"),
    )


def main() -> None:
    settings = load_streaming_settings()

    # Clear local checkpoint on container restart to stay aligned with fresh simulation runs
    if CHECKPOINT_DIR.exists():
        shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session(settings["shuffle_partitions"])
    schema = get_telemetry_schema()

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings["kafka_bootstrap"])
        .option("subscribe", settings["topic_raw_telemetry"])
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    output_stream = build_windowed_metrics(
        raw_stream=raw_stream,
        schema=schema,
        window_seconds=settings["window_seconds"],
        watermark_seconds=settings["watermark_seconds"],
    )

    query = (
        output_stream.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings["kafka_bootstrap"])
        .option("topic", settings["topic_windowed_metrics"])
        .option("checkpointLocation", str(CHECKPOINT_DIR))
        .outputMode("append")
        .trigger(processingTime=f"{settings['trigger_seconds']} seconds")
        .start()
    )

    print(
        f"Spark Structured Streaming started: {settings['topic_raw_telemetry']} "
        f"-> {settings['topic_windowed_metrics']} "
        f"(window={settings['window_seconds']}s, watermark={settings['watermark_seconds']}s)"
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
