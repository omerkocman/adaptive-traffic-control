import json
import logging
import os
from pathlib import Path
import time

from kafka import KafkaConsumer, KafkaProducer
import traci
import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent.parent
JUNCTIONS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "junctions.yaml"
SCENARIOS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "scenarios.yaml"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("sumo-producer")


def load_yaml_file(config_path: Path) -> dict:
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as file_handle:
        return yaml.safe_load(file_handle)


def parse_bool_env(var_name: str, default: bool = False) -> bool:
    raw = os.getenv(var_name, str(default)).strip().lower()
    return raw in ("1", "true", "yes", "on")


def load_settings() -> dict:
    junctions_cfg = load_yaml_file(JUNCTIONS_CONFIG_PATH)
    scenarios_cfg = load_yaml_file(SCENARIOS_CONFIG_PATH)

    return {
        "sumo_host": os.getenv("SUMO_HOST", "sumo"),
        "sumo_port": int(os.getenv("SUMO_PORT", "8813")),
        "scenario": os.getenv("SCENARIO", "bottleneck"),
        "seed": int(os.getenv("SUMO_SEED", "42")),
        "control_mode": os.getenv("CONTROL_MODE", "adaptive").strip().lower(),
        "step_delay_ms": int(os.getenv("STEP_DELAY_MS", "200")),
        "loop_simulation": parse_bool_env("LOOP_SIMULATION", False),
        "end_seconds": int(scenarios_cfg["simulation"]["end_seconds"]),
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "topic_raw_telemetry": os.getenv("TOPIC_RAW_TELEMETRY", "traffic.raw.telemetry"),
        "topic_control_commands": os.getenv("TOPIC_CONTROL_COMMANDS", "traffic.control.commands"),
        "topic_control_applied": os.getenv("TOPIC_CONTROL_APPLIED", "traffic.control.applied"),
        "junctions": junctions_cfg["junctions"],
        "valid_plans": set(junctions_cfg["plans"].values()),
        "fixed_plan": junctions_cfg["plans"]["fixed"],
    }


class SumoKafkaBridge:
    def __init__(self, settings: dict) -> None:
        self.settings = settings
        self.producer = None
        self.consumer = None
        self.loop_cycle = 1
        self.messages_sent = 0
        self.commands_applied = 0

        self.junctions_by_code = {}
        for junction in settings["junctions"]:
            self.junctions_by_code[junction["code"]] = junction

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
                break
            except Exception as exc:
                logger.warning("Kafka producer connect attempt %d failed: %s", attempt, exc)
                time.sleep(2)

        if self.producer is None:
            raise RuntimeError(f"Could not connect to Kafka at {bootstrap}")

        if self.settings["control_mode"] == "adaptive":
            self.consumer = KafkaConsumer(
                self.settings["topic_control_commands"],
                bootstrap_servers=bootstrap,
                group_id="sumo-traci-actuator",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
            )

        logger.info(
            "Connecting to SUMO TraCI at %s:%d",
            self.settings["sumo_host"],
            self.settings["sumo_port"],
        )
        traci.init(
            port=self.settings["sumo_port"],
            host=self.settings["sumo_host"],
            numRetries=30,
        )
        self.set_all_fixed_plan()
        logger.info("Connected to SUMO TraCI and Kafka successfully.")

    def set_all_fixed_plan(self) -> None:
        fixed_plan = self.settings["fixed_plan"]
        for junction in self.settings["junctions"]:
            traci.trafficlight.setProgram(junction["tl_id"], fixed_plan)

    def collect_edge_group_metrics(self, edge_ids: list[str]) -> dict:
        queue_length = 0
        vehicle_count = 0
        waiting_sum = 0.0
        weighted_speed_sum = 0.0
        raw_speed_sum = 0.0
        occupancy_sum = 0.0

        for edge_id in edge_ids:
            halting = int(traci.edge.getLastStepHaltingNumber(edge_id))
            veh_num = int(traci.edge.getLastStepVehicleNumber(edge_id))
            edge_wait = float(traci.edge.getWaitingTime(edge_id))
            edge_speed = float(traci.edge.getLastStepMeanSpeed(edge_id))
            edge_occ = float(traci.edge.getLastStepOccupancy(edge_id)) * 100.0

            queue_length += halting
            vehicle_count += veh_num
            waiting_sum += edge_wait
            weighted_speed_sum += edge_speed * veh_num
            raw_speed_sum += edge_speed
            occupancy_sum += edge_occ

        return {
            "queue_length": queue_length,
            "vehicle_count": vehicle_count,
            "waiting_sum": waiting_sum,
            "weighted_speed_sum": weighted_speed_sum,
            "raw_speed_sum": raw_speed_sum,
            "occupancy_sum": occupancy_sum,
            "edge_count": len(edge_ids),
        }

    def collect_junction_telemetry(
        self,
        junction: dict,
        sim_time: float,
        arrived_vehicles: int,
        running_vehicles: int,
    ) -> dict:
        main_stats = self.collect_edge_group_metrics(junction["main_edges"])
        side_stats = self.collect_edge_group_metrics(junction["side_edges"])

        total_vehicles = main_stats["vehicle_count"] + side_stats["vehicle_count"]
        total_edges = main_stats["edge_count"] + side_stats["edge_count"]
        total_queue = main_stats["queue_length"] + side_stats["queue_length"]

        avg_waiting_time = 0.0
        if total_vehicles > 0:
            avg_waiting_time = (
                main_stats["waiting_sum"] + side_stats["waiting_sum"]
            ) / total_vehicles

        avg_speed = 0.0
        if total_vehicles > 0:
            avg_speed = (
                main_stats["weighted_speed_sum"] + side_stats["weighted_speed_sum"]
            ) / total_vehicles
        elif total_edges > 0:
            avg_speed = (
                main_stats["raw_speed_sum"] + side_stats["raw_speed_sum"]
            ) / total_edges

        lane_occupancy = 0.0
        if total_edges > 0:
            lane_occupancy = (
                main_stats["occupancy_sum"] + side_stats["occupancy_sum"]
            ) / total_edges

        active_plan = traci.trafficlight.getProgram(junction["tl_id"])
        event_ts_ms = int(time.time() * 1000)

        return {
            "event_ts_ms": event_ts_ms,
            "sim_time": round(sim_time, 1),
            "loop_cycle": self.loop_cycle,
            "scenario": self.settings["scenario"],
            "seed": self.settings["seed"],
            "control_mode": self.settings["control_mode"],
            "junction_code": junction["code"],
            "tl_id": junction["tl_id"],
            "active_plan": active_plan,
            "queue_length": total_queue,
            "main_queue_length": main_stats["queue_length"],
            "side_queue_length": side_stats["queue_length"],
            "avg_waiting_time": round(avg_waiting_time, 2),
            "avg_speed": round(avg_speed, 2),
            "lane_occupancy": round(lane_occupancy, 2),
            "vehicle_count": total_vehicles,
            "arrived_vehicles": arrived_vehicles,
            "running_vehicles": running_vehicles,
        }

    def apply_pending_commands(self, sim_time: float) -> None:
        if self.consumer is None:
            return

        records_by_partition = self.consumer.poll(timeout_ms=0)
        if not records_by_partition:
            return

        for records in records_by_partition.values():
            for record in records:
                command = record.value
                junction_code = command.get("junction_code", "")
                target_plan = command.get("target_plan", "")

                if junction_code not in self.junctions_by_code:
                    logger.warning("Ignoring command for unknown junction: %s", junction_code)
                    continue

                if target_plan not in self.settings["valid_plans"]:
                    logger.warning("Ignoring unknown target plan: %s", target_plan)
                    continue

                junction = self.junctions_by_code[junction_code]
                tl_id = junction["tl_id"]
                previous_plan = traci.trafficlight.getProgram(tl_id)

                traci.trafficlight.setProgram(tl_id, target_plan)
                applied_ts_ms = int(time.time() * 1000)
                source_event_ts_ms = int(command.get("source_event_ts_ms", applied_ts_ms))
                decision_ts_ms = int(command.get("decision_ts_ms", applied_ts_ms))
                end_to_end_latency_ms = max(0, applied_ts_ms - source_event_ts_ms)
                self.commands_applied += 1

                applied_event = {
                    "applied_ts_ms": applied_ts_ms,
                    "source_event_ts_ms": source_event_ts_ms,
                    "decision_ts_ms": decision_ts_ms,
                    "end_to_end_latency_ms": end_to_end_latency_ms,
                    "sim_time": round(sim_time, 1),
                    "loop_cycle": self.loop_cycle,
                    "scenario": self.settings["scenario"],
                    "seed": self.settings["seed"],
                    "control_mode": self.settings["control_mode"],
                    "junction_code": junction_code,
                    "tl_id": tl_id,
                    "previous_plan": previous_plan,
                    "applied_plan": target_plan,
                    "density_level": command.get("density_level", ""),
                    "reason": command.get("reason", ""),
                }

                self.producer.send(
                    self.settings["topic_control_applied"],
                    key=junction_code,
                    value=applied_event,
                )
                logger.info(
                    "Applied plan change %s: %s -> %s (e2e_latency=%dms)",
                    junction_code,
                    previous_plan,
                    target_plan,
                    end_to_end_latency_ms,
                )

    def reload_simulation(self) -> None:
        scenario = self.settings["scenario"]
        seed = self.settings["seed"]
        config_path = f"/app/sumo/scenarios/{scenario}/simulation.sumocfg"
        self.loop_cycle += 1
        logger.info("Looping simulation (cycle=%d, scenario=%s)", self.loop_cycle, scenario)
        traci.load(["-c", config_path, "--seed", str(seed)])
        self.set_all_fixed_plan()

    def run(self) -> None:
        self.connect()
        end_seconds = self.settings["end_seconds"]
        step_delay_sec = self.settings["step_delay_ms"] / 1000.0
        raw_topic = self.settings["topic_raw_telemetry"]

        try:
            while True:
                traci.simulationStep()
                sim_time = float(traci.simulation.getTime())
                arrived = int(traci.simulation.getArrivedNumber())
                running = int(traci.vehicle.getIDCount())

                for junction in self.settings["junctions"]:
                    telemetry = self.collect_junction_telemetry(
                        junction=junction,
                        sim_time=sim_time,
                        arrived_vehicles=arrived,
                        running_vehicles=running,
                    )
                    self.producer.send(
                        raw_topic,
                        key=junction["code"],
                        value=telemetry,
                    )
                    self.messages_sent += 1

                self.apply_pending_commands(sim_time)

                if int(sim_time) % 30 == 0:
                    logger.info(
                        "sim_time=%.0fs cycle=%d running_vehs=%d sent=%d applied=%d",
                        sim_time,
                        self.loop_cycle,
                        running,
                        self.messages_sent,
                        self.commands_applied,
                    )

                if sim_time >= end_seconds:
                    if self.settings["loop_simulation"]:
                        self.reload_simulation()
                    else:
                        logger.info("Simulation reached end_seconds=%d. Stopping.", end_seconds)
                        break

                if step_delay_sec > 0:
                    time.sleep(step_delay_sec)
        finally:
            self.close()

    def close(self) -> None:
        if self.producer is not None:
            self.producer.flush()
            self.producer.close()
        if self.consumer is not None:
            self.consumer.close()
        try:
            traci.close()
        except Exception:
            pass
        logger.info("Producer shut down cleanly.")


def main() -> None:
    settings = load_settings()
    bridge = SumoKafkaBridge(settings)
    bridge.run()


if __name__ == "__main__":
    main()
