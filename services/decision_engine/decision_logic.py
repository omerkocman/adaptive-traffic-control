LEVEL_RANK = {
    "low": 0,
    "medium": 1,
    "high": 2,
}


class JunctionState:
    def __init__(self, initial_plan: str, loop_cycle: int = 1) -> None:
        self.current_level = "low"
        self.current_plan = initial_plan
        self.pending_plan = ""
        self.pending_level = ""
        self.consecutive_count = 0
        self.last_change_sim_time = -999.0
        self.last_sim_time = -1.0
        self.last_loop_cycle = loop_cycle


class ThresholdDecisionEngine:
    def __init__(self, thresholds_cfg: dict, plans_cfg: dict) -> None:
        self.thresholds = thresholds_cfg
        self.plans = plans_cfg
        self.states = {}

    def get_or_create_state(
        self,
        junction_code: str,
        sim_time: float,
        loop_cycle: int,
    ) -> JunctionState:
        if junction_code not in self.states:
            self.states[junction_code] = JunctionState(
                initial_plan=self.plans["low"],
                loop_cycle=loop_cycle,
            )

        state = self.states[junction_code]

        # Reset per-junction memory when simulation restarts a new loop cycle
        if loop_cycle != state.last_loop_cycle or sim_time < state.last_sim_time:
            state = JunctionState(
                initial_plan=self.plans["low"],
                loop_cycle=loop_cycle,
            )
            self.states[junction_code] = state

        state.last_sim_time = sim_time
        return state

    def is_high_triggered(self, metrics: dict) -> tuple[bool, str]:
        high_cfg = self.thresholds["high"]
        queue = float(metrics.get("avg_queue_length", 0.0))
        wait = float(metrics.get("avg_waiting_time", 0.0))
        occ = float(metrics.get("avg_lane_occupancy", 0.0))
        speed = float(metrics.get("avg_speed", 0.0))
        vehicles = float(metrics.get("avg_vehicle_count", 0.0))

        reasons = []
        if queue >= float(high_cfg["queue_length"]):
            reasons.append(f"queue={queue:.1f}>={high_cfg['queue_length']}")
        if wait >= float(high_cfg["waiting_time"]):
            reasons.append(f"wait={wait:.1f}>={high_cfg['waiting_time']}")
        if occ >= float(high_cfg["lane_occupancy"]):
            reasons.append(f"occ={occ:.1f}>={high_cfg['lane_occupancy']}")
        if vehicles > 0 and speed <= float(high_cfg["max_speed"]):
            reasons.append(f"speed={speed:.1f}<={high_cfg['max_speed']}")

        if reasons:
            return True, "high:" + ",".join(reasons)
        return False, ""

    def is_medium_triggered(self, metrics: dict) -> tuple[bool, str]:
        med_cfg = self.thresholds["medium"]
        queue = float(metrics.get("avg_queue_length", 0.0))
        wait = float(metrics.get("avg_waiting_time", 0.0))
        occ = float(metrics.get("avg_lane_occupancy", 0.0))
        speed = float(metrics.get("avg_speed", 0.0))
        vehicles = float(metrics.get("avg_vehicle_count", 0.0))

        reasons = []
        if queue >= float(med_cfg["queue_length"]):
            reasons.append(f"queue={queue:.1f}>={med_cfg['queue_length']}")
        if wait >= float(med_cfg["waiting_time"]):
            reasons.append(f"wait={wait:.1f}>={med_cfg['waiting_time']}")
        if occ >= float(med_cfg["lane_occupancy"]):
            reasons.append(f"occ={occ:.1f}>={med_cfg['lane_occupancy']}")
        if vehicles > 0 and speed <= float(med_cfg["max_speed"]):
            reasons.append(f"speed={speed:.1f}<={med_cfg['max_speed']}")

        if reasons:
            return True, "medium:" + ",".join(reasons)
        return False, ""

    def can_exit_level(self, metrics: dict, exit_cfg: dict) -> bool:
        queue = float(metrics.get("avg_queue_length", 0.0))
        wait = float(metrics.get("avg_waiting_time", 0.0))
        occ = float(metrics.get("avg_lane_occupancy", 0.0))
        speed = float(metrics.get("avg_speed", 0.0))

        return (
            queue <= float(exit_cfg["queue_length"])
            and wait <= float(exit_cfg["waiting_time"])
            and occ <= float(exit_cfg["lane_occupancy"])
            and speed >= float(exit_cfg["min_speed"])
        )

    def classify_density(self, metrics: dict, current_level: str) -> tuple[str, str]:
        high_hit, high_reason = self.is_high_triggered(metrics)
        if high_hit:
            return "high", high_reason

        hysteresis = self.thresholds["hysteresis"]
        if current_level == "high":
            if self.can_exit_level(metrics, hysteresis["exit_high"]):
                if self.can_exit_level(metrics, hysteresis["exit_medium"]):
                    return "low", "hysteresis_exit_to_low"
                return "medium", "hysteresis_exit_high"
            return "high", "hysteresis_hold_high"

        med_hit, med_reason = self.is_medium_triggered(metrics)
        if med_hit:
            return "medium", med_reason

        if current_level == "medium":
            if self.can_exit_level(metrics, hysteresis["exit_medium"]):
                return "low", "hysteresis_exit_medium"
            return "medium", "hysteresis_hold_medium"

        return "low", "normal_flow"

    def select_plan(self, target_level: str, metrics: dict) -> str:
        if target_level == "low":
            return self.plans["low"]

        main_queue = float(metrics.get("avg_main_queue", 0.0))
        side_queue = float(metrics.get("avg_side_queue", 0.0))
        ratio = float(self.thresholds.get("side_dominance_ratio", 1.15))

        if target_level == "high":
            if side_queue > main_queue * ratio and side_queue >= 3.0:
                return self.plans["high_side"]
            return self.plans["high_main"]

        if side_queue > main_queue * ratio and side_queue >= 4.0:
            return self.plans["high_side"]
        return self.plans["medium"]

    def evaluate_window(self, metrics: dict) -> dict | None:
        junction_code = str(metrics.get("junction_code", ""))
        if not junction_code:
            return None

        sim_time = float(metrics.get("sim_time", 0.0))
        loop_cycle = int(metrics.get("loop_cycle", 1))
        state = self.get_or_create_state(junction_code, sim_time, loop_cycle)

        target_level, reason = self.classify_density(metrics, state.current_level)
        target_plan = self.select_plan(target_level, metrics)

        if target_plan == state.current_plan and target_level == state.current_level:
            state.pending_plan = ""
            state.pending_level = ""
            state.consecutive_count = 0
            return None

        if target_plan == state.pending_plan and target_level == state.pending_level:
            state.consecutive_count += 1
        else:
            state.pending_plan = target_plan
            state.pending_level = target_level
            state.consecutive_count = 1

        is_escalation = LEVEL_RANK[target_level] >= LEVEL_RANK[state.current_level]
        required_windows = int(self.thresholds["consecutive_windows_up"])
        if not is_escalation:
            required_windows = int(self.thresholds["consecutive_windows_down"])

        if state.consecutive_count < required_windows:
            return None

        cooldown = float(self.thresholds["cooldown_sim_seconds"])
        elapsed = sim_time - state.last_change_sim_time
        if elapsed < cooldown:
            return None

        previous_plan = state.current_plan
        state.current_level = target_level
        state.current_plan = target_plan
        state.pending_plan = ""
        state.pending_level = ""
        state.consecutive_count = 0
        state.last_change_sim_time = sim_time

        return {
            "junction_code": junction_code,
            "tl_id": str(metrics.get("tl_id", "")),
            "previous_plan": previous_plan,
            "target_plan": target_plan,
            "density_level": target_level,
            "reason": reason,
            "sim_time": sim_time,
            "loop_cycle": loop_cycle,
            "scenario": str(metrics.get("scenario", "")),
            "seed": int(metrics.get("seed", 0)),
            "source_event_ts_ms": int(metrics.get("source_event_ts_ms", 0)),
            "avg_queue_length": float(metrics.get("avg_queue_length", 0.0)),
            "avg_waiting_time": float(metrics.get("avg_waiting_time", 0.0)),
            "avg_speed": float(metrics.get("avg_speed", 0.0)),
            "avg_lane_occupancy": float(metrics.get("avg_lane_occupancy", 0.0)),
        }
