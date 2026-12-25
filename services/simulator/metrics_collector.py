import json
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path


def parse_tripinfo(tripinfo_path: Path) -> dict:
    """Parse completed vehicles from SUMO tripinfo XML output."""
    if not tripinfo_path.exists():
        raise FileNotFoundError(f"Tripinfo file not found: {tripinfo_path}")

    tree = ET.parse(tripinfo_path)
    root = tree.getroot()

    arrived = 0
    total_duration = 0.0
    total_waiting_time = 0.0
    total_time_loss = 0.0
    total_stops = 0
    total_route_length = 0.0

    for el in root.findall("tripinfo"):
        # Skip unfinished vehicles if write-unfinished is ever enabled
        if float(el.attrib.get("arrival", "-1")) < 0:
            continue

        arrived += 1
        total_duration += float(el.attrib.get("duration", 0.0))
        total_waiting_time += float(el.attrib.get("waitingTime", 0.0))
        total_time_loss += float(el.attrib.get("timeLoss", 0.0))
        total_stops += int(el.attrib.get("waitingCount", 0))
        total_route_length += float(el.attrib.get("routeLength", 0.0))

    if arrived == 0:
        return {
            "arrived_vehicles": 0,
            "avg_travel_time_s": 0.0,
            "avg_waiting_time_s": 0.0,
            "avg_time_loss_s": 0.0,
            "avg_stops": 0.0,
            "total_stops": 0,
            "avg_speed_ms": 0.0,
            "avg_route_length_m": 0.0,
        }

    # Distance-weighted mean speed avoids skew from very short trips
    avg_speed_ms = (total_route_length / total_duration) if total_duration > 0 else 0.0

    return {
        "arrived_vehicles": arrived,
        "avg_travel_time_s": round(total_duration / arrived, 2),
        "avg_waiting_time_s": round(total_waiting_time / arrived, 2),
        "avg_time_loss_s": round(total_time_loss / arrived, 2),
        "avg_stops": round(total_stops / arrived, 2),
        "total_stops": total_stops,
        "avg_speed_ms": round(avg_speed_ms, 2),
        "avg_route_length_m": round(total_route_length / arrived, 2),
    }


def build_run_summary(
    run_id: str,
    scenario: str,
    control_mode: str,
    seed: int,
    sim_duration_s: int,
    departed_vehicles: int,
    unfinished_vehicles: int,
    teleport_count: int,
    plan_switches: int,
    e2e_latencies_ms: list[int],
    trip_stats: dict,
) -> dict:
    """Combine SUMO tripinfo stats with TraCI counters into a ClickHouse row."""
    arrived = int(trip_stats["arrived_vehicles"])
    throughput_vph = (
        round((arrived / sim_duration_s) * 3600.0, 2) if sim_duration_s > 0 else 0.0
    )

    avg_e2e = (
        round(sum(e2e_latencies_ms) / len(e2e_latencies_ms), 1)
        if e2e_latencies_ms
        else None
    )
    max_e2e = int(max(e2e_latencies_ms)) if e2e_latencies_ms else None

    return {
        "run_id": run_id,
        "scenario": scenario,
        "control_mode": control_mode,
        "seed": int(seed),
        "sim_duration_s": int(sim_duration_s),
        "departed_vehicles": int(departed_vehicles),
        "arrived_vehicles": arrived,
        "unfinished_vehicles": int(unfinished_vehicles),
        "teleport_count": int(teleport_count),
        "throughput_veh_per_hour": throughput_vph,
        "avg_travel_time_s": float(trip_stats["avg_travel_time_s"]),
        "avg_waiting_time_s": float(trip_stats["avg_waiting_time_s"]),
        "avg_time_loss_s": float(trip_stats["avg_time_loss_s"]),
        "avg_stops": float(trip_stats["avg_stops"]),
        "total_stops": int(trip_stats["total_stops"]),
        "avg_speed_ms": float(trip_stats["avg_speed_ms"]),
        "avg_route_length_m": float(trip_stats["avg_route_length_m"]),
        "plan_switches": int(plan_switches),
        "avg_e2e_latency_ms": avg_e2e,
        "max_e2e_latency_ms": max_e2e,
    }


def write_run_summary_to_clickhouse(
    summary: dict,
    host: str,
    port: str,
    database: str,
    user: str,
    password: str,
) -> None:
    """Insert one run summary row into ClickHouse via HTTP JSONEachRow."""
    query = urllib.parse.quote("INSERT INTO run_summaries FORMAT JSONEachRow")
    url = f"http://{host}:{port}/?database={database}&query={query}"
    payload = (json.dumps(summary) + "\n").encode("utf-8")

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