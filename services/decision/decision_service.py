import json
import os
import time

from kafka import KafkaConsumer, KafkaProducer


def load_config() -> dict:
    return {
        "high_enter_q": float(os.getenv("DECISION_HIGH_ENTER_QUEUE", "4.0")),
        "high_enter_w": float(os.getenv("DECISION_HIGH_ENTER_WAIT", "35.0")),
        "high_exit_q": float(os.getenv("DECISION_HIGH_EXIT_QUEUE", "2.5")),
        "high_exit_w": float(os.getenv("DECISION_HIGH_EXIT_WAIT", "20.0")),
        "med_enter_q": float(os.getenv("DECISION_MED_ENTER_QUEUE", "1.5")),
        "med_enter_w": float(os.getenv("DECISION_MED_ENTER_WAIT", "12.0")),
        "med_exit_q": float(os.getenv("DECISION_MED_EXIT_QUEUE", "0.8")),
        "med_exit_w": float(os.getenv("DECISION_MED_EXIT_WAIT", "6.0")),
        "consecutive_windows": int(os.getenv("DECISION_CONSECUTIVE_WINDOWS", "2")),
        "cooldown_sim_s": int(os.getenv("DECISION_COOLDOWN_SIM_SECONDS", "40")),
    }


def classify_density(current_density: str, queue: float, wait: float, cfg: dict) -> str:
    """Classify junction density with hysteresis to prevent oscillation."""
    if current_density == "high":
        if queue < cfg["high_exit_q"] and wait < cfg["high_exit_w"]:
            if queue >= cfg["med_enter_q"] or wait >= cfg["med_enter_w"]:
                return "medium"
            return "low"
        return "high"

    if queue >= cfg["high_enter_q"] or wait >= cfg["high_enter_w"]:
        return "high"

    if current_density == "medium":
        if queue < cfg["med_exit_q"] and wait < cfg["med_exit_w"]:
            return "low"
        return "medium"

    if queue >= cfg["med_enter_q"] or wait >= cfg["med_enter_w"]:
        return "medium"

    return "low"


def select_target_plan(density: str, metric: dict) -> str:
    if density == "low":
        return "plan_low"
    if density == "medium":
        return "plan_medium"

    d1_q = float(metric.get("avg_dir1_queue", 0.0))
    d2_q = float(metric.get("avg_dir2_queue", 0.0))
    if d1_q > d2_q:
        return "plan_high_dir1"
    if d2_q > d1_q:
        return "plan_high_dir2"

    d1_w = float(metric.get("avg_dir1_waiting_time", 0.0))
    d2_w = float(metric.get("avg_dir2_waiting_time", 0.0))
    return "plan_high_dir1" if d1_w >= d2_w else "plan_high_dir2"


def main() -> None:
    KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    TOPIC_METRICS = os.getenv("KAFKA_TOPIC_METRICS", "traffic.metrics")
    TOPIC_DECISIONS = os.getenv("KAFKA_TOPIC_DECISIONS", "traffic.decisions")
    CFG = load_config()

    consumer = KafkaConsumer(
        TOPIC_METRICS,
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        group_id="decision-service-group",
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP.split(","))

    print(f"[INFO] Decision Service started | {TOPIC_METRICS} -> {TOPIC_DECISIONS}")
    print(f"[INFO] Threshold config: {CFG}")

    # State isolated per (run_id, junction_id) so consecutive runs never leak state
    states: dict[tuple[str, str], dict] = {}

    try:
        for msg in consumer:
            metric = json.loads(msg.value.decode("utf-8"))

            if metric.get("control_mode") != "adaptive":
                continue

            run_id = metric["run_id"]
            junction_id = metric["junction_id"]
            win_end = int(metric["window_end_sim_time"])

            key = (run_id, junction_id)
            state = states.setdefault(
                key,
                {
                    "density": "low",
                    "current_program": metric.get("active_program", "fixed_default"),
                    "last_window_end": -1,
                    "last_switch_sim_time": -9999,
                    "pending_plan": None,
                    "pending_streak": 0,
                },
            )

            # Ignore out-of-order older windows if Spark emitted multiple windows in one batch
            if win_end <= state["last_window_end"]:
                continue
            state["last_window_end"] = win_end

            avg_q = float(metric["avg_queue_length"])
            avg_w = float(metric["avg_waiting_time"])

            new_density = classify_density(state["density"], avg_q, avg_w, CFG)
            state["density"] = new_density
            target_plan = select_target_plan(new_density, metric)

            if target_plan == state["current_program"]:
                state["pending_plan"] = None
                state["pending_streak"] = 0
                continue

            if target_plan == state["pending_plan"]:
                state["pending_streak"] += 1
            else:
                state["pending_plan"] = target_plan
                state["pending_streak"] = 1

            if state["pending_streak"] < CFG["consecutive_windows"]:
                continue

            if (win_end - state["last_switch_sim_time"]) < CFG["cooldown_sim_s"]:
                continue

            old_program = state["current_program"]
            decided_at_ms = int(time.time() * 1000)

            reason = (
                f"density={new_density} ({state['pending_streak']} windows) | "
                f"q={avg_q:.2f}, w={avg_w:.1f}s, "
                f"d1_q={float(metric['avg_dir1_queue']):.2f}, "
                f"d2_q={float(metric['avg_dir2_queue']):.2f}"
            )

            decision = {
                "run_id": run_id,
                "scenario": metric["scenario"],
                "control_mode": metric["control_mode"],
                "seed": int(metric["seed"]),
                "junction_id": junction_id,
                "sim_time": win_end,
                "density_level": new_density,
                "old_program": old_program,
                "new_program": target_plan,
                "reason": reason,
                "produced_at_ms": int(metric["latest_produced_at_ms"]),
                "decided_at_ms": decided_at_ms,
            }

            producer.send(
                TOPIC_DECISIONS,
                key=junction_id.encode("utf-8"),
                value=json.dumps(decision).encode("utf-8"),
            )
            producer.flush()

            state["current_program"] = target_plan
            state["last_switch_sim_time"] = win_end
            state["pending_plan"] = None
            state["pending_streak"] = 0

            print(
                f"[DECISION] t={win_end:>4}s | {junction_id:<48} | "
                f"{old_program} -> {target_plan} | {reason}"
            )
    finally:
        consumer.close()
        producer.close()
        print("[INFO] Decision Service stopped cleanly.")


if __name__ == "__main__":
    main()