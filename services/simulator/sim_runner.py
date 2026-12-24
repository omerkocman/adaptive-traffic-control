import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import traci
from kafka import KafkaProducer


def discover_junctions() -> dict[str, dict]:
    """Find adaptive-ready traffic lights and split incoming lanes into dir1/dir2."""
    junctions = {}

    for tl_id in sorted(traci.trafficlight.getIDList()):
        logics = traci.trafficlight.getAllProgramLogics(tl_id)
        base_logic = next(
            (lg for lg in logics if lg.programID == "fixed_default"),
            logics[0] if logics else None,
        )
        if base_logic is None:
            continue

        major_phases = [
            p
            for p in base_logic.phases
            if "y" not in p.state.lower()
            and "g" in p.state.lower()
            and int(p.duration) >= 15
        ]
        if len(major_phases) != 2:
            continue

        controlled_links = traci.trafficlight.getControlledLinks(tl_id)

        def lanes_for_phase(state: str) -> set[str]:
            lanes = set()
            for idx, ch in enumerate(state):
                if ch in ("G", "g") and idx < len(controlled_links):
                    for link in controlled_links[idx]:
                        lanes.add(link[0])
            return lanes

        dir1_raw = lanes_for_phase(major_phases[0].state)
        dir2_raw = lanes_for_phase(major_phases[1].state)

        dir1_lanes = sorted(dir1_raw - dir2_raw) or sorted(dir1_raw)
        dir2_lanes = sorted(dir2_raw - dir1_raw) or sorted(dir2_raw)
        all_lanes = sorted(dir1_raw | dir2_raw)

        junctions[tl_id] = {
            "all_lanes": all_lanes,
            "dir1_lanes": dir1_lanes,
            "dir2_lanes": dir2_lanes,
        }

    return junctions


def collect_lane_metrics(lanes: list[str]) -> dict:
    """Read live traffic metrics for a list of incoming lanes."""
    if not lanes:
        return {
            "vehicle_count": 0,
            "queue_length": 0,
            "avg_speed": 0.0,
            "waiting_time": 0.0,
            "occupancy": 0.0,
        }

    vehicle_count = sum(traci.lane.getLastStepVehicleNumber(l) for l in lanes)
    queue_length = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
    waiting_time = sum(traci.lane.getWaitingTime(l) for l in lanes)
    avg_speed = sum(traci.lane.getLastStepMeanSpeed(l) for l in lanes) / len(lanes)
    occupancy = sum(traci.lane.getLastStepOccupancy(l) for l in lanes) / len(lanes)

    return {
        "vehicle_count": int(vehicle_count),
        "queue_length": int(queue_length),
        "avg_speed": round(avg_speed, 2),
        "waiting_time": round(waiting_time, 2),
        "occupancy": round(occupancy, 4),
    }


def build_kafka_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def build_telemetry_event(
    run_id: str,
    scenario: str,
    control_mode: str,
    seed: int,
    sim_time: float,
    tl_id: str,
    info: dict,
) -> dict:
    total = collect_lane_metrics(info["all_lanes"])
    d1 = collect_lane_metrics(info["dir1_lanes"])
    d2 = collect_lane_metrics(info["dir2_lanes"])

    return {
        "run_id": run_id,
        "scenario": scenario,
        "control_mode": control_mode,
        "seed": seed,
        "sim_time": int(sim_time),
        "produced_at_ms": int(time.time() * 1000),
        "junction_id": tl_id,
        "active_program": traci.trafficlight.getProgram(tl_id),
        "vehicle_count": total["vehicle_count"],
        "queue_length": total["queue_length"],
        "avg_speed": total["avg_speed"],
        "waiting_time": total["waiting_time"],
        "occupancy": total["occupancy"],
        "dir1_queue": d1["queue_length"],
        "dir2_queue": d2["queue_length"],
        "dir1_waiting_time": d1["waiting_time"],
        "dir2_waiting_time": d2["waiting_time"],
    }


def main() -> None:
    NET_DIR = os.getenv("SUMO_NETWORK_DIR", "sumo/network")
    NET_FILE = os.getenv("SUMO_NETWORK_FILE", "network.net.xml")
    TLS_DIR = os.getenv("SUMO_TLS_DIR", "sumo/tls")
    ROUTES_DIR = os.getenv("SUMO_ROUTES_DIR", "sumo/routes")
    SCENARIO = os.getenv("SUMO_SCENARIO", "surge_1")
    SEED = int(os.getenv("SUMO_SEED", "42"))
    SIM_DURATION = int(os.getenv("SUMO_SIM_DURATION", "1200"))
    STEP_SLEEP = float(os.getenv("SUMO_STEP_SLEEP", "0.05"))
    CONTROL_MODE = os.getenv("CONTROL_MODE", "fixed")

    KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "traffic.raw")

    NET_NAME = NET_FILE.removesuffix(".net.xml").removesuffix(".xml")
    NET_PATH = Path(NET_DIR) / NET_FILE
    TLS_PATH = Path(TLS_DIR) / f"{NET_NAME}_tls_plans.add.xml"
    ROUTE_PATH = Path(ROUTES_DIR) / f"{NET_NAME}_{SCENARIO}.rou.xml"

    for p in (NET_PATH, TLS_PATH, ROUTE_PATH):
        if not p.exists():
            print(f"[ERROR] Required SUMO file not found: {p}")
            sys.exit(1)

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    RUN_ID = f"{SCENARIO}_{CONTROL_MODE}_s{SEED}_{ts}"

    sumo_cmd = [
        "sumo",
        "-n", str(NET_PATH),
        "-a", str(TLS_PATH),
        "-r", str(ROUTE_PATH),
        "--seed", str(SEED),
        "--no-step-log",
    ]

    producer = build_kafka_producer(KAFKA_BOOTSTRAP)
    print(f"[INFO] Kafka producer connected: {KAFKA_BOOTSTRAP} -> {TOPIC_RAW}")
    print(
        f"[INFO] Starting SUMO | run_id={RUN_ID} | duration={SIM_DURATION}s | sleep={STEP_SLEEP}s"
    )
    traci.start(sumo_cmd)

    sent_count = 0
    try:
        junctions = discover_junctions()
        print(f"[INFO] Adaptive junctions discovered: {len(junctions)}")

        for step in range(1, SIM_DURATION + 1):
            traci.simulationStep()
            sim_time = traci.simulation.getTime()

            for tl_id, info in junctions.items():
                event = build_telemetry_event(
                    run_id=RUN_ID,
                    scenario=SCENARIO,
                    control_mode=CONTROL_MODE,
                    seed=SEED,
                    sim_time=sim_time,
                    tl_id=tl_id,
                    info=info,
                )
                producer.send(TOPIC_RAW, key=tl_id, value=event)
                sent_count += 1

            if step % 30 == 0:
                producer.flush()
                print(f"[INFO] sim_time={int(sim_time):>4}s | sent={sent_count} msgs")

            if STEP_SLEEP > 0:
                time.sleep(STEP_SLEEP)

        producer.flush()
        print(f"[INFO] Simulation finished. Total messages sent: {sent_count}")
    finally:
        traci.close()
        producer.close()
        print("[INFO] TraCI and Kafka connections closed cleanly.")


if __name__ == "__main__":
    main()