import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import traci
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from metrics_collector import (
    build_run_summary,
    parse_tripinfo,
    write_run_summary_to_clickhouse,
)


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


def build_decision_consumer(bootstrap_servers: str, topic: str) -> KafkaConsumer:
    """Assign all partitions directly at the tail for zero rebalance delay."""
    consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers.split(","))
    partitions = consumer.partitions_for_topic(topic) or {0}
    tps = [TopicPartition(topic, p) for p in sorted(partitions)]
    consumer.assign(tps)
    consumer.seek_to_end(*tps)
    return consumer


def write_decision_to_clickhouse(
    row: dict,
    host: str,
    port: str,
    database: str,
    user: str,
    password: str,
) -> None:
    """Insert an applied control decision (with E2E latency) into ClickHouse."""
    query = urllib.parse.quote("INSERT INTO control_decisions FORMAT JSONEachRow")
    url = f"http://{host}:{port}/?database={database}&query={query}"
    payload = (json.dumps(row) + "\n").encode("utf-8")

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
        with urllib.request.urlopen(req, timeout=5) as resp:
            if resp.status != 200:
                print(f"[WARN] ClickHouse returned HTTP {resp.status}")
    except (urllib.error.HTTPError, urllib.error.URLError) as exc:
        print(f"[WARN] Failed to write decision to ClickHouse: {exc}")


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


def apply_pending_decisions(
    consumer: KafkaConsumer,
    run_id: str,
    sim_time: float,
    junctions: dict[str, dict],
    ch_cfg: dict,
) -> list[int]:
    """Non-blocking poll of traffic.decisions; apply program switches via TraCI."""
    latencies: list[int] = []
    records_by_tp = consumer.poll(timeout_ms=0)

    for messages in records_by_tp.values():
        for msg in messages:
            decision = json.loads(msg.value.decode("utf-8"))
            if decision.get("run_id") != run_id:
                continue

            tl_id = decision.get("junction_id")
            new_program = decision.get("new_program")
            if tl_id not in junctions or not new_program:
                continue

            old_program = traci.trafficlight.getProgram(tl_id)
            traci.trafficlight.setProgram(tl_id, new_program)
            applied_at_ms = int(time.time() * 1000)

            produced_at_ms = int(decision["produced_at_ms"])
            decided_at_ms = int(decision["decided_at_ms"])
            e2e_latency_ms = applied_at_ms - produced_at_ms

            ch_row = {
                "run_id": run_id,
                "scenario": decision["scenario"],
                "control_mode": decision["control_mode"],
                "seed": int(decision["seed"]),
                "junction_id": tl_id,
                "sim_time": int(sim_time),
                "density_level": decision["density_level"],
                "old_program": old_program,
                "new_program": new_program,
                "reason": decision["reason"],
                "produced_at_ms": produced_at_ms,
                "decided_at_ms": decided_at_ms,
                "applied_at_ms": applied_at_ms,
                "e2e_latency_ms": e2e_latency_ms,
            }
            write_decision_to_clickhouse(ch_row, **ch_cfg)

            print(
                f"[APPLIED] t={int(sim_time):>4}s | {tl_id:<48} | "
                f"{old_program} -> {new_program} | e2e={e2e_latency_ms}ms"
            )
            latencies.append(e2e_latency_ms)

    return latencies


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
    TOPIC_DECISIONS = os.getenv("KAFKA_TOPIC_DECISIONS", "traffic.decisions")

    CH_CFG = {
        "host": os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        "port": os.getenv("CLICKHOUSE_HTTP_PORT", "8123"),
        "database": os.getenv("CLICKHOUSE_DB", "traffic_db"),
        "user": os.getenv("CLICKHOUSE_USER", "traffic_user"),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
    }

    NET_NAME = NET_FILE.removesuffix(".net.xml").removesuffix(".xml")
    NET_PATH = Path(NET_DIR) / NET_FILE
    TLS_PATH = Path(TLS_DIR) / f"{NET_NAME}_tls_plans.add.xml"
    ROUTE_PATH = Path(ROUTES_DIR) / f"{NET_NAME}_{SCENARIO}.rou.xml"

    for p in (NET_PATH, TLS_PATH, ROUTE_PATH):
        if not p.exists():
            print(f"[ERROR] Required SUMO file not found: {p}")
            sys.exit(1)

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    RUN_ID = os.getenv("RUN_ID") or f"{SCENARIO}_{CONTROL_MODE}_s{SEED}_{ts}"

    OUTPUT_DIR = Path(os.getenv("SUMO_OUTPUT_DIR", "/tmp/sumo_outputs"))
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    tripinfo_path = OUTPUT_DIR / f"{RUN_ID}_tripinfo.xml"

    sumo_cmd = [
        "sumo",
        "-n", str(NET_PATH),
        "-a", str(TLS_PATH),
        "-r", str(ROUTE_PATH),
        "--seed", str(SEED),
        "--tripinfo-output", str(tripinfo_path),
        "--no-step-log",
    ]

    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP.split(","))
    decision_consumer = None
    if CONTROL_MODE == "adaptive":
        decision_consumer = build_decision_consumer(KAFKA_BOOTSTRAP, TOPIC_DECISIONS)
        print(f"[INFO] Decision consumer ready: {TOPIC_DECISIONS}")

    print(f"[INFO] Kafka producer connected: {KAFKA_BOOTSTRAP} -> {TOPIC_RAW}")
    print(
        f"[INFO] Starting SUMO | run_id={RUN_ID} | mode={CONTROL_MODE} "
        f"| duration={SIM_DURATION}s | sleep={STEP_SLEEP}s"
    )
    traci.start(sumo_cmd)

    sent_count = 0
    applied_total = 0
    departed_total = 0
    teleport_total = 0
    unfinished_vehicles = 0
    e2e_latencies_ms: list[int] = []
    sim_completed = False

    try:
        junctions = discover_junctions()
        print(f"[INFO] Adaptive junctions discovered: {len(junctions)}")

        for step in range(1, SIM_DURATION + 1):
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            departed_total += traci.simulation.getDepartedNumber()
            teleport_total += traci.simulation.getStartingTeleportNumber()

            if decision_consumer is not None:
                latencies = apply_pending_decisions(
                    decision_consumer, RUN_ID, sim_time, junctions, CH_CFG
                )
                e2e_latencies_ms.extend(latencies)
                applied_total += len(latencies)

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
                producer.send(
                    TOPIC_RAW,
                    key=tl_id.encode("utf-8"),
                    value=json.dumps(event).encode("utf-8"),
                )
                sent_count += 1

            if step % 10 == 0:
                producer.flush()

            if step % 30 == 0:
                print(
                    f"[INFO] sim_time={int(sim_time):>4}s | sent={sent_count} msgs "
                    f"| applied={applied_total} switches"
                )

            if STEP_SLEEP > 0:
                time.sleep(STEP_SLEEP)

        producer.flush()
        unfinished_vehicles = traci.vehicle.getIDCount()
        sim_completed = True
        print(
            f"[INFO] Simulation finished. Total sent: {sent_count} | "
            f"Total plan switches applied: {applied_total}"
        )
    finally:
        traci.close()
        producer.close()
        if decision_consumer is not None:
            decision_consumer.close()
        print("[INFO] TraCI and Kafka connections closed cleanly.")

    if sim_completed and tripinfo_path.exists():
        trip_stats = parse_tripinfo(tripinfo_path)
        summary = build_run_summary(
            run_id=RUN_ID,
            scenario=SCENARIO,
            control_mode=CONTROL_MODE,
            seed=SEED,
            sim_duration_s=SIM_DURATION,
            departed_vehicles=departed_total,
            unfinished_vehicles=unfinished_vehicles,
            teleport_count=teleport_total,
            plan_switches=applied_total,
            e2e_latencies_ms=e2e_latencies_ms,
            trip_stats=trip_stats,
        )
        write_run_summary_to_clickhouse(summary, **CH_CFG)
        print(
            f"[SUMMARY] arrived={summary['arrived_vehicles']}/{summary['departed_vehicles']} | "
            f"unfinished={summary['unfinished_vehicles']} | teleports={summary['teleport_count']} | "
            f"throughput={summary['throughput_veh_per_hour']:.1f} veh/h | "
            f"travel={summary['avg_travel_time_s']:.2f}s | wait={summary['avg_waiting_time_s']:.2f}s | "
            f"timeLoss={summary['avg_time_loss_s']:.2f}s | stops={summary['avg_stops']:.2f} | "
            f"speed={summary['avg_speed_ms']:.2f}m/s"
        )
        if os.getenv("KEEP_TRIPINFO", "0") != "1":
            tripinfo_path.unlink(missing_ok=True)
    elif sim_completed:
        print(f"[WARN] Tripinfo file not found after run: {tripinfo_path}")


if __name__ == "__main__":
    main()