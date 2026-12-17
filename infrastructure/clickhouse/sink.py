import base64
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
import urllib.parse
import urllib.request

from kafka import KafkaConsumer
import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent.parent
JUNCTIONS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "junctions.yaml"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("clickhouse-sink")


def format_utc_ms(epoch_ms: int) -> str:
    dt = datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def load_junction_metadata(config_path: Path = JUNCTIONS_CONFIG_PATH) -> dict[str, dict]:
    if not config_path.exists():
        raise FileNotFoundError(f"Junction config not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as file_handle:
        config = yaml.safe_load(file_handle)

    metadata = {}
    for item in config["junctions"]:
        metadata[item["code"]] = {
            "name": item.get("name", item["code"]),
            "lat": float(item.get("lat", 0.0)),
            "lon": float(item.get("lon", 0.0)),
        }
    return metadata


def load_settings() -> dict:
    return {
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "topic_windowed_metrics": os.getenv("TOPIC_WINDOWED_METRICS", "traffic.metrics.windowed"),
        "topic_control_applied": os.getenv("TOPIC_CONTROL_APPLIED", "traffic.control.applied"),
        "clickhouse_host": os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        "clickhouse_port": int(os.getenv("CLICKHOUSE_PORT", "8123")),
        "clickhouse_db": os.getenv("CLICKHOUSE_DB", "traffic"),
        "clickhouse_user": os.getenv("CLICKHOUSE_USER", "default"),
        "clickhouse_password": os.getenv("CLICKHOUSE_PASSWORD", "trafficpass"),
        "junction_meta": load_junction_metadata(),
    }


class ClickHouseSink:
    def __init__(self, settings: dict) -> None:
        self.settings = settings
        self.consumer = None
        self.base_url = f"http://{settings['clickhouse_host']}:{settings['clickhouse_port']}/"
        token = f"{settings['clickhouse_user']}:{settings['clickhouse_password']}".encode("utf-8")
        self.auth_header = "Basic " + base64.b64encode(token).decode("ascii")
        self.metrics_inserted = 0
        self.events_inserted = 0

    def wait_for_clickhouse(self) -> None:
        ping_url = f"{self.base_url}ping"
        for attempt in range(1, 31):
            try:
                with urllib.request.urlopen(ping_url, timeout=3) as response:
                    if response.status == 200:
                        logger.info("Connected to ClickHouse at %s", self.base_url)
                        return
            except Exception as exc:
                logger.warning("ClickHouse ping attempt %d failed: %s", attempt, exc)
                time.sleep(2)
        raise RuntimeError(f"ClickHouse not reachable at {ping_url}")

    def connect(self) -> None:
        self.wait_for_clickhouse()
        topics = [
            self.settings["topic_windowed_metrics"],
            self.settings["topic_control_applied"],
        ]
        bootstrap = self.settings["kafka_bootstrap"]

        for attempt in range(1, 21):
            try:
                self.consumer = KafkaConsumer(
                    *topics,
                    bootstrap_servers=bootstrap,
                    group_id="clickhouse-analytics-sink",
                    auto_offset_reset="earliest",
                    enable_auto_commit=True,
                    value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
                )
                logger.info("ClickHouse sink subscribed to topics: %s", ", ".join(topics))
                return
            except Exception as exc:
                logger.warning("Kafka connect attempt %d failed: %s", attempt, exc)
                time.sleep(2)

        raise RuntimeError(f"Could not connect to Kafka at {bootstrap}")

    def insert_json_row(self, table_name: str, row: dict) -> None:
        db = self.settings["clickhouse_db"]
        query = urllib.parse.quote(f"INSERT INTO {db}.{table_name} FORMAT JSONEachRow")
        url = f"{self.base_url}?query={query}"
        payload = (json.dumps(row) + "\n").encode("utf-8")

        request = urllib.request.Request(
            url,
            data=payload,
            method="POST",
            headers={
                "Authorization": self.auth_header,
                "Content-Type": "application/json",
            },
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            response.read()

    def handle_windowed_metric(self, data: dict) -> None:
        code = str(data.get("junction_code", ""))
        meta = self.settings["junction_meta"].get(code, {"name": code, "lat": 0.0, "lon": 0.0})

        source_ts = int(data.get("source_event_ts_ms", 0))
        processed_ts = int(data.get("processed_ts_ms", int(time.time() * 1000)))
        spark_latency = max(0, processed_ts - source_ts) if source_ts > 0 else 0

        row = {
            "recorded_at": format_utc_ms(processed_ts),
            "window_start": str(data.get("window_start", "")),
            "window_end": str(data.get("window_end", "")),
            "junction_code": code,
            "junction_name": meta["name"],
            "tl_id": str(data.get("tl_id", "")),
            "lat": meta["lat"],
            "lon": meta["lon"],
            "scenario": str(data.get("scenario", "")),
            "seed": int(data.get("seed", 0)),
            "control_mode": str(data.get("control_mode", "")),
            "active_plan": str(data.get("active_plan", "")),
            "sim_time": float(data.get("sim_time", 0.0)),
            "loop_cycle": int(data.get("loop_cycle", 1)),
            "avg_queue_length": float(data.get("avg_queue_length", 0.0)),
            "max_queue_length": int(data.get("max_queue_length", 0)),
            "avg_main_queue": float(data.get("avg_main_queue", 0.0)),
            "avg_side_queue": float(data.get("avg_side_queue", 0.0)),
            "avg_waiting_time": float(data.get("avg_waiting_time", 0.0)),
            "avg_speed": float(data.get("avg_speed", 0.0)),
            "avg_lane_occupancy": float(data.get("avg_lane_occupancy", 0.0)),
            "avg_vehicle_count": float(data.get("avg_vehicle_count", 0.0)),
            "total_arrived": int(data.get("total_arrived", 0)),
            "records_in_window": int(data.get("records_in_window", 0)),
            "records_per_second": float(data.get("records_per_second", 0.0)),
            "source_event_ts_ms": source_ts,
            "processed_ts_ms": processed_ts,
            "spark_latency_ms": spark_latency,
        }
        self.insert_json_row("windowed_metrics", row)
        self.metrics_inserted += 1

    def handle_control_applied(self, data: dict) -> None:
        code = str(data.get("junction_code", ""))
        meta = self.settings["junction_meta"].get(code, {"name": code, "lat": 0.0, "lon": 0.0})
        applied_ts = int(data.get("applied_ts_ms", int(time.time() * 1000)))

        row = {
            "applied_at": format_utc_ms(applied_ts),
            "junction_code": code,
            "junction_name": meta["name"],
            "tl_id": str(data.get("tl_id", "")),
            "scenario": str(data.get("scenario", "")),
            "seed": int(data.get("seed", 0)),
            "control_mode": str(data.get("control_mode", "")),
            "sim_time": float(data.get("sim_time", 0.0)),
            "loop_cycle": int(data.get("loop_cycle", 1)),
            "previous_plan": str(data.get("previous_plan", "")),
            "applied_plan": str(data.get("applied_plan", "")),
            "density_level": str(data.get("density_level", "")),
            "reason": str(data.get("reason", "")),
            "source_event_ts_ms": int(data.get("source_event_ts_ms", 0)),
            "decision_ts_ms": int(data.get("decision_ts_ms", 0)),
            "applied_ts_ms": applied_ts,
            "end_to_end_latency_ms": int(data.get("end_to_end_latency_ms", 0)),
        }
        self.insert_json_row("control_events", row)
        self.events_inserted += 1
        logger.info(
            "Stored control event %s: %s -> %s (e2e=%dms)",
            code,
            row["previous_plan"],
            row["applied_plan"],
            row["end_to_end_latency_ms"],
        )

    def run(self) -> None:
        self.connect()
        metrics_topic = self.settings["topic_windowed_metrics"]
        applied_topic = self.settings["topic_control_applied"]

        try:
            for record in self.consumer:
                try:
                    if record.topic == metrics_topic:
                        self.handle_windowed_metric(record.value)
                    elif record.topic == applied_topic:
                        self.handle_control_applied(record.value)

                    total = self.metrics_inserted + self.events_inserted
                    if total % 30 == 0:
                        logger.info(
                            "Inserted rows: windowed_metrics=%d, control_events=%d",
                            self.metrics_inserted,
                            self.events_inserted,
                        )
                except Exception as exc:
                    logger.error("Failed to insert record from %s: %s", record.topic, exc)
        finally:
            if self.consumer is not None:
                self.consumer.close()
            logger.info("ClickHouse sink shut down cleanly.")


def main() -> None:
    settings = load_settings()
    sink = ClickHouseSink(settings)
    sink.run()


if __name__ == "__main__":
    main()
