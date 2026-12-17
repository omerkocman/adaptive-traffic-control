import json
import logging
import os
from pathlib import Path
import time

from kafka import KafkaConsumer, KafkaProducer
import yaml

from decision_logic import ThresholdDecisionEngine

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent.parent
THRESHOLDS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "thresholds.yaml"
JUNCTIONS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "junctions.yaml"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("decision-engine")


def load_yaml_file(config_path: Path) -> dict:
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as file_handle:
        return yaml.safe_load(file_handle)


def load_settings() -> dict:
    thresholds_cfg = load_yaml_file(THRESHOLDS_CONFIG_PATH)
    junctions_cfg = load_yaml_file(JUNCTIONS_CONFIG_PATH)

    return {
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "topic_windowed_metrics": os.getenv("TOPIC_WINDOWED_METRICS", "traffic.metrics.windowed"),
        "topic_control_commands": os.getenv("TOPIC_CONTROL_COMMANDS", "traffic.control.commands"),
        "control_mode": os.getenv("CONTROL_MODE", "adaptive").strip().lower(),
        "thresholds": thresholds_cfg["thresholds"],
        "plans": junctions_cfg["plans"],
    }


class DecisionService:
    def __init__(self, settings: dict) -> None:
        self.settings = settings
        self.engine = ThresholdDecisionEngine(
            thresholds_cfg=settings["thresholds"],
            plans_cfg=settings["plans"],
        )
        self.consumer = None
        self.producer = None
        self.windows_processed = 0
        self.commands_emitted = 0

    def connect(self) -> None:
        bootstrap = self.settings["kafka_bootstrap"]

        for attempt in range(1, 21):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=bootstrap,
                    key_serializer=lambda k: k.encode("utf-8"),
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    acks=1,
                )
                self.consumer = KafkaConsumer(
                    self.settings["topic_windowed_metrics"],
                    bootstrap_servers=bootstrap,
                    group_id="traffic-decision-engine",
                    auto_offset_reset="latest",
                    enable_auto_commit=True,
                    value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
                )
                break
            except Exception as exc:
                logger.warning("Kafka connect attempt %d failed: %s", attempt, exc)
                time.sleep(2)

        if self.producer is None or self.consumer is None:
            raise RuntimeError(f"Could not connect to Kafka at {bootstrap}")

        logger.info(
            "Decision engine started (mode=%s, input=%s, output=%s)",
            self.settings["control_mode"],
            self.settings["topic_windowed_metrics"],
            self.settings["topic_control_commands"],
        )

    def run(self) -> None:
        self.connect()
        commands_topic = self.settings["topic_control_commands"]

        try:
            for record in self.consumer:
                metrics = record.value
                self.windows_processed += 1

                record_mode = str(
                    metrics.get("control_mode", self.settings["control_mode"])
                ).strip().lower()
                if record_mode != "adaptive":
                    continue

                command = self.engine.evaluate_window(metrics)
                if command is None:
                    continue

                command["decision_ts_ms"] = int(time.time() * 1000)
                self.producer.send(
                    commands_topic,
                    key=command["junction_code"],
                    value=command,
                )
                self.producer.flush()
                self.commands_emitted += 1

                logger.info(
                    "Decision %s (sim=%.0fs): %s -> %s [%s] (%s)",
                    command["junction_code"],
                    command["sim_time"],
                    command["previous_plan"],
                    command["target_plan"],
                    command["density_level"],
                    command["reason"],
                )
        finally:
            self.close()

    def close(self) -> None:
        if self.producer is not None:
            self.producer.flush()
            self.producer.close()
        if self.consumer is not None:
            self.consumer.close()
        logger.info("Decision engine shut down cleanly.")


def main() -> None:
    settings = load_settings()
    service = DecisionService(settings)
    service.run()


if __name__ == "__main__":
    main()
