from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_SCENARIOS = ["normal", "surge_1", "surge_2"]
DEFAULT_MODES = ["fixed", "adaptive"]
DEFAULT_SEEDS = [42, 123, 2026]

SUMMARY_CSV_COLUMNS = [
    "run_id",
    "scenario",
    "control_mode",
    "seed",
    "sim_duration_s",
    "departed_vehicles",
    "arrived_vehicles",
    "unfinished_vehicles",
    "teleport_count",
    "throughput_veh_per_hour",
    "avg_travel_time_s",
    "avg_waiting_time_s",
    "avg_time_loss_s",
    "avg_stops",
    "total_stops",
    "avg_speed_ms",
    "avg_route_length_m",
    "plan_switches",
    "avg_e2e_latency_ms",
    "max_e2e_latency_ms",
    "metrics_rows",
    "wall_time_s",
    "created_at",
]


def sql_escape(value: str) -> str:
    return value.replace("'", "''")


def query_clickhouse_json(sql: str) -> list[dict]:
    """Run a ClickHouse query inside the clickhouse container and return JSON rows."""
    payload = f"{sql.strip().rstrip(';')}\nFORMAT JSONEachRow\n"
    cmd = [
        "docker",
        "exec",
        "-i",
        "clickhouse",
        "sh",
        "-c",
        'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB"',
    ]
    res = subprocess.run(
        cmd,
        input=payload,
        text=True,
        capture_output=True,
        encoding="utf-8",
        check=True,
    )
    rows: list[dict] = []
    for line in res.stdout.splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def ensure_services_ready(warmup_seconds: int, timeout_seconds: int = 90) -> None:
    """Start core services and wait until Spark Streaming logs its startup banner."""
    print("[INFO] Starting core services (kafka, clickhouse, spark-processor, decision-service)...")
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", "kafka", "clickhouse"],
        check=True,
    )
    subprocess.run(
        ["docker", "compose", "up", "-d", "spark-processor", "decision-service"],
        check=True,
    )

    print("[INFO] Waiting for spark-processor to initialize...")
    deadline = time.time() + timeout_seconds
    spark_ready = False
    while time.time() < deadline:
        logs = subprocess.run(
            ["docker", "logs", "--tail", "80", "spark-processor"],
            text=True,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
        )
        combined = (logs.stdout or "") + "\n" + (logs.stderr or "")
        if "[INFO] window=" in combined:
            spark_ready = True
            break
        time.sleep(2)

    if not spark_ready:
        print("[WARN] Spark startup banner not detected within timeout; continuing anyway.")
    else:
        print(f"[INFO] Spark is up. Waiting {warmup_seconds}s for stream/decision warmup...")
        time.sleep(warmup_seconds)


def run_single_experiment(
    run_id: str,
    scenario: str,
    mode: str,
    seed: int,
    duration: int,
    step_sleep: float,
    keep_tripinfo: bool,
) -> tuple[bool, float]:
    """Execute one simulator run in Docker and return (succeeded, wall_time_s)."""
    cmd = [
        "docker",
        "compose",
        "run",
        "--rm",
        "-T",
        "-e",
        f"RUN_ID={run_id}",
        "-e",
        f"SUMO_SCENARIO={scenario}",
        "-e",
        f"CONTROL_MODE={mode}",
        "-e",
        f"SUMO_SEED={seed}",
        "-e",
        f"SUMO_SIM_DURATION={duration}",
        "-e",
        f"SUMO_STEP_SLEEP={step_sleep}",
        "-e",
        f"KEEP_TRIPINFO={'1' if keep_tripinfo else '0'}",
        "simulator",
    ]
    start = time.time()
    res = subprocess.run(cmd)
    elapsed = round(time.time() - start, 1)
    return res.returncode == 0, elapsed


def fetch_run_summary(run_id: str) -> dict | None:
    safe_id = sql_escape(run_id)
    rows = query_clickhouse_json(
        f"SELECT * FROM run_summaries WHERE run_id = '{safe_id}' ORDER BY created_at DESC LIMIT 1"
    )
    return rows[0] if rows else None


def fetch_metrics_row_count(run_id: str) -> int:
    safe_id = sql_escape(run_id)
    rows = query_clickhouse_json(
        f"SELECT count() AS cnt FROM junction_metrics WHERE run_id = '{safe_id}'"
    )
    return int(rows[0]["cnt"]) if rows else 0


def save_outputs(
    manifest_path: Path,
    latest_manifest_path: Path,
    csv_path: Path,
    latest_csv_path: Path,
    manifest: dict,
    summary_rows: list[dict],
) -> None:
    manifest_text = json.dumps(manifest, indent=2)
    manifest_path.write_text(manifest_text, encoding="utf-8")
    latest_manifest_path.write_text(manifest_text, encoding="utf-8")

    for path in (csv_path, latest_csv_path):
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=SUMMARY_CSV_COLUMNS, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(summary_rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run paired SUMO traffic experiments (fixed vs adaptive) and export ClickHouse summaries."
    )
    parser.add_argument("--scenarios", nargs="+", default=DEFAULT_SCENARIOS)
    parser.add_argument("--modes", nargs="+", default=DEFAULT_MODES)
    parser.add_argument("--seeds", nargs="+", type=int, default=DEFAULT_SEEDS)
    parser.add_argument("--duration", type=int, default=1200)
    parser.add_argument("--sleep", type=float, default=0.1)
    parser.add_argument("--warmup-seconds", type=int, default=12)
    parser.add_argument("--cooldown-seconds", type=int, default=5)
    parser.add_argument("--flush-wait-seconds", type=int, default=4)
    parser.add_argument("--output-dir", default="results")
    parser.add_argument("--batch-tag", default=None)
    parser.add_argument("--keep-tripinfo", action="store_true")
    parser.add_argument("--skip-service-check", action="store_true")
    parser.add_argument("--stop-on-error", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    batch_tag = args.batch_tag or datetime.now(timezone.utc).strftime("exp_%Y%m%d_%H%M%S")

    # Pair fixed and adaptive back-to-back for each (scenario, seed)
    plan: list[tuple[str, int, str, str]] = []
    for scenario in args.scenarios:
        for seed in args.seeds:
            for mode in args.modes:
                run_id = f"{scenario}_{mode}_s{seed}_{batch_tag}"
                plan.append((scenario, seed, mode, run_id))

    total = len(plan)
    print(f"[INFO] Experiment batch: {batch_tag} | total_runs={total}")
    print(
        f"[INFO] scenarios={args.scenarios} | seeds={args.seeds} | modes={args.modes} "
        f"| duration={args.duration}s | sleep={args.sleep}s"
    )

    if args.dry_run:
        for idx, (scenario, seed, mode, run_id) in enumerate(plan, start=1):
            print(f"  [{idx:>2}/{total}] {run_id} (scenario={scenario}, mode={mode}, seed={seed})")
        return

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = output_dir / f"{batch_id_safe(batch_tag)}_manifest.json"
    latest_manifest_path = output_dir / "latest_manifest.json"
    csv_path = output_dir / f"{batch_id_safe(batch_tag)}_run_summaries.csv"
    latest_csv_path = output_dir / "latest_run_summaries.csv"

    if not args.skip_service_check:
        ensure_services_ready(warmup_seconds=args.warmup_seconds)

    manifest: dict = {
        "batch_tag": batch_tag,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "duration_s": args.duration,
        "step_sleep_s": args.sleep,
        "scenarios": args.scenarios,
        "modes": args.modes,
        "seeds": args.seeds,
        "total_planned": total,
        "runs": [],
    }
    summary_rows: list[dict] = []

    failures = 0
    for idx, (scenario, seed, mode, run_id) in enumerate(plan, start=1):
        print(f"\n{'=' * 72}")
        print(f"[RUN {idx}/{total}] {run_id}")
        print(f"{'=' * 72}")

        ok, elapsed_s = run_single_experiment(
            run_id=run_id,
            scenario=scenario,
            mode=mode,
            seed=seed,
            duration=args.duration,
            step_sleep=args.sleep,
            keep_tripinfo=args.keep_tripinfo,
        )

        record: dict = {
            "run_id": run_id,
            "scenario": scenario,
            "control_mode": mode,
            "seed": seed,
            "status": "ok" if ok else "failed",
            "wall_time_s": elapsed_s,
            "metrics_rows": 0,
        }

        if ok:
            if args.flush_wait_seconds > 0:
                time.sleep(args.flush_wait_seconds)
            summary = fetch_run_summary(run_id)
            metrics_rows = fetch_metrics_row_count(run_id)
            record["metrics_rows"] = metrics_rows

            if summary is None:
                record["status"] = "missing_summary"
                failures += 1
                print(f"[WARN] No row found in ClickHouse run_summaries for {run_id}")
            else:
                row = dict(summary)
                row["metrics_rows"] = metrics_rows
                row["wall_time_s"] = elapsed_s
                summary_rows.append(row)
                print(
                    f"[CHECK] run_id={run_id} | wall={elapsed_s}s | metrics_rows={metrics_rows} "
                    f"| arrived={row['arrived_vehicles']}/{row['departed_vehicles']} "
                    f"| wait={row['avg_waiting_time_s']}s | switches={row['plan_switches']}"
                )
        else:
            failures += 1
            print(f"[ERROR] Run failed with non-zero exit code: {run_id}")

        manifest["runs"].append(record)
        save_outputs(
            manifest_path,
            latest_manifest_path,
            csv_path,
            latest_csv_path,
            manifest,
            summary_rows,
        )

        if not ok and args.stop_on_error:
            print("[ERROR] Stopping early due to --stop-on-error.")
            break

        if idx < total and args.cooldown_seconds > 0:
            time.sleep(args.cooldown_seconds)

    manifest["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    manifest["completed_summaries"] = len(summary_rows)
    manifest["failures"] = failures
    save_outputs(
        manifest_path,
        latest_manifest_path,
        csv_path,
        latest_csv_path,
        manifest,
        summary_rows,
    )

    print(f"\n{'=' * 72}")
    print(f"[DONE] Batch {batch_tag}: {len(summary_rows)}/{total} summaries saved | failures={failures}")
    print(f"[DONE] Manifest: {manifest_path}")
    print(f"[DONE] CSV:      {csv_path}")
    print(f"{'=' * 72}")

    if failures > 0:
        sys.exit(1)


def batch_id_safe(tag: str) -> str:
    return "".join(ch if (ch.isalnum() or ch in ("_", "-")) else "_" for ch in tag)


if __name__ == "__main__":
    main()