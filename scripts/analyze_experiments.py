from __future__ import annotations

import argparse
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

METRICS = [
    ("departed_vehicles", "Departed Vehicles", "context"),
    ("arrived_vehicles", "Arrived Vehicles", "higher"),
    ("unfinished_vehicles", "Unfinished Vehicles", "lower"),
    ("throughput_veh_per_hour", "Throughput (veh/h)", "higher"),
    ("avg_waiting_time_s", "Avg Waiting Time (s)", "lower"),
    ("avg_travel_time_s", "Avg Travel Time (s)", "lower"),
    ("avg_time_loss_s", "Avg Time Loss (s)", "lower"),
    ("avg_stops", "Avg Stops per Vehicle", "lower"),
    ("avg_speed_ms", "Avg Speed (m/s)", "higher"),
    ("avg_queue_length", "Avg Queue Length (veh/junction)", "lower"),
    ("max_queue_length", "Peak Max Queue Length (veh)", "lower"),
]


def to_float(val: str | None) -> float | None:
    if val is None:
        return None
    s = str(val).strip()
    if s == "" or s in ("\\N", "None", "null"):
        return None
    return float(s)


def mean_std(values: list[float]) -> tuple[float, float]:
    if not values:
        return 0.0, 0.0
    m = statistics.mean(values)
    sd = statistics.stdev(values) if len(values) >= 2 else 0.0
    return m, sd


def load_and_merge_csvs(paths: list[Path]) -> list[dict]:
    by_run_id: dict[str, dict] = {}
    for path in paths:
        if not path.exists():
            print(f"[WARN] CSV not found, skipping: {path}")
            continue
        with path.open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                by_run_id[row["run_id"]] = row

    scenario_order = {"normal": 0, "surge_1": 1, "surge_2": 2}
    mode_order = {"fixed": 0, "adaptive": 1}
    return sorted(
        by_run_id.values(),
        key=lambda r: (
            scenario_order.get(r["scenario"], 99),
            int(r["seed"]),
            mode_order.get(r["control_mode"], 99),
            r["run_id"],
        ),
    )


def save_merged_csv(rows: list[dict], out_path: Path) -> None:
    if not rows:
        return
    with out_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def compute_comparison(
    rows: list[dict], expected_windows: int, junctions: int
) -> tuple[list[dict], dict]:
    grouped: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for row in rows:
        grouped[(row["scenario"], row["control_mode"])].append(row)

    scenarios = sorted(
        {r["scenario"] for r in rows},
        key=lambda s: {"normal": 0, "surge_1": 1, "surge_2": 2}.get(s, 99),
    )

    comp_rows: list[dict] = []
    for scenario in scenarios:
        fixed_rows = grouped.get((scenario, "fixed"), [])
        adapt_rows = grouped.get((scenario, "adaptive"), [])
        if not fixed_rows or not adapt_rows:
            continue

        for key, label, better in METRICS:
            f_clean = [v for r in fixed_rows if (v := to_float(r.get(key))) is not None]
            a_clean = [v for r in adapt_rows if (v := to_float(r.get(key))) is not None]
            if not f_clean or not a_clean:
                continue
            f_mean, f_std = mean_std(f_clean)
            a_mean, a_std = mean_std(a_clean)
            pct = ((a_mean - f_mean) / f_mean * 100.0) if f_mean != 0 else 0.0

            comp_rows.append(
                {
                    "scenario": scenario,
                    "metric": key,
                    "label": label,
                    "better": better,
                    "fixed_n": len(f_clean),
                    "fixed_mean": round(f_mean, 2),
                    "fixed_std": round(f_std, 2),
                    "adaptive_n": len(a_clean),
                    "adaptive_mean": round(a_mean, 2),
                    "adaptive_std": round(a_std, 2),
                    "pct_change": round(pct, 2),
                }
            )

    wall_times = [to_float(r.get("wall_time_s")) for r in rows]
    valid_walls = [w for w in wall_times if w is not None and w > 0]
    durations = [to_float(r.get("sim_duration_s")) for r in rows]
    metrics_rows_list = [int(to_float(r.get("metrics_rows")) or 0) for r in rows]
    teleports = [int(to_float(r.get("teleport_count")) or 0) for r in rows]

    raw_rates = []
    win_rates = []
    for d, w, m in zip(durations, wall_times, metrics_rows_list):
        if d and w and w > 0:
            raw_rates.append((d * junctions) / w)
            win_rates.append(m / w)

    adaptive_rows = [r for r in rows if r["control_mode"] == "adaptive"]
    e2e_avgs = [
        v for r in adaptive_rows if (v := to_float(r.get("avg_e2e_latency_ms"))) is not None
    ]
    e2e_maxs = [
        v for r in adaptive_rows if (v := to_float(r.get("max_e2e_latency_ms"))) is not None
    ]

    switches_by_scenario: dict[str, float] = {}
    e2e_by_scenario: dict[str, dict] = {}
    for scenario in scenarios:
        s_adapt = grouped.get((scenario, "adaptive"), [])
        sw = [to_float(r.get("plan_switches")) or 0.0 for r in s_adapt]
        ev = [v for r in s_adapt if (v := to_float(r.get("avg_e2e_latency_ms"))) is not None]
        em = [v for r in s_adapt if (v := to_float(r.get("max_e2e_latency_ms"))) is not None]
        if sw:
            switches_by_scenario[scenario] = round(statistics.mean(sw), 1)
        if ev:
            e2e_by_scenario[scenario] = {
                "avg_ms": round(statistics.mean(ev), 1),
                "max_ms": int(max(em)) if em else None,
            }

    sys_metrics = {
        "total_runs": len(rows),
        "adaptive_runs": len(adaptive_rows),
        "total_teleports": sum(teleports),
        "complete_window_runs": sum(1 for m in metrics_rows_list if m == expected_windows),
        "expected_windows_per_run": expected_windows,
        "avg_wall_time_s": round(statistics.mean(valid_walls), 2) if valid_walls else 0.0,
        "avg_raw_records_per_sec": round(statistics.mean(raw_rates), 2) if raw_rates else 0.0,
        "avg_window_records_per_sec": round(statistics.mean(win_rates), 2) if win_rates else 0.0,
        "overall_avg_e2e_latency_ms": round(statistics.mean(e2e_avgs), 1) if e2e_avgs else None,
        "overall_max_e2e_latency_ms": int(max(e2e_maxs)) if e2e_maxs else None,
        "avg_plan_switches_by_scenario": switches_by_scenario,
        "e2e_latency_by_scenario": e2e_by_scenario,
    }
    return comp_rows, sys_metrics


def write_markdown_report(comp_rows: list[dict], sys_metrics: dict, out_path: Path) -> None:
    lines = [
        "# Adaptive vs Fixed Signal Control — Experiment Comparison",
        "",
        f"- **Total runs analyzed:** {sys_metrics['total_runs']}",
        f"- **Spark window completeness:** {sys_metrics['complete_window_runs']}/{sys_metrics['total_runs']} runs with {sys_metrics['expected_windows_per_run']} rows",
        f"- **Total teleports:** {sys_metrics['total_teleports']}",
        f"- **Avg raw ingestion rate (paced at sleep=0.1s):** ~{sys_metrics['avg_raw_records_per_sec']} msg/s",
        f"- **Avg window output rate:** ~{sys_metrics['avg_window_records_per_sec']} rows/s",
        f"- **Overall E2E decision latency (adaptive):** avg `{sys_metrics['overall_avg_e2e_latency_ms']} ms`, max `{sys_metrics['overall_max_e2e_latency_ms']} ms`",
        "",
        "## Traffic Performance (Mean ± Std across Seeds)",
        "",
        "| Scenario | Metric | Fixed | Adaptive | Change (%) |",
        "| --- | --- | --- | --- | --- |",
    ]
    for r in comp_rows:
        sign = "+" if r["pct_change"] > 0 else ""
        lines.append(
            f"| `{r['scenario']}` | {r['label']} | {r['fixed_mean']:.2f} ± {r['fixed_std']:.2f} | "
            f"{r['adaptive_mean']:.2f} ± {r['adaptive_std']:.2f} | {sign}{r['pct_change']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "> **Note:** `avg_queue_length` and `max_queue_length` are aggregated from ClickHouse `junction_metrics` (per-junction 10 s windows across all 6 adaptive junctions). Because `junction_metrics.avg_waiting_time` sums lane waiting times per junction, per-vehicle waiting time in the table above uses SUMO `tripinfo` (`avg_waiting_time_s`).",
            "",
            "## Adaptive Control Latency & Stability",
            "",
            "| Scenario | Avg Plan Switches | Avg E2E Latency (ms) | Max E2E Latency (ms) |",
            "| --- | --- | --- | --- |",
        ]
    )
    for sc, sw in sys_metrics["avg_plan_switches_by_scenario"].items():
        lat = sys_metrics["e2e_latency_by_scenario"].get(sc, {})
        lines.append(f"| `{sc}` | {sw} | {lat.get('avg_ms', 'N/A')} | {lat.get('max_ms', 'N/A')} |")

    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def generate_figures(comp_rows: list[dict], sys_metrics: dict, out_dir: Path) -> None:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("[WARN] matplotlib not installed. Skipping PNG charts. Run: pip install matplotlib")
        return

    out_dir.mkdir(parents=True, exist_ok=True)
    scenarios = list(dict.fromkeys(r["scenario"] for r in comp_rows))
    lookup = {(r["scenario"], r["metric"]): r for r in comp_rows}

    def save_grouped_bar(
        metric_key: str, ylabel: str, title: str, filename: str, fmt: str = "%.1f"
    ) -> None:
        fixed_means = [lookup[(s, metric_key)]["fixed_mean"] for s in scenarios]
        fixed_stds = [lookup[(s, metric_key)]["fixed_std"] for s in scenarios]
        adapt_means = [lookup[(s, metric_key)]["adaptive_mean"] for s in scenarios]
        adapt_stds = [lookup[(s, metric_key)]["adaptive_std"] for s in scenarios]

        x = list(range(len(scenarios)))
        width = 0.36
        fig, ax = plt.subplots(figsize=(8, 4.8))
        b1 = ax.bar(
            [i - width / 2 for i in x], fixed_means, width, yerr=fixed_stds, capsize=4, label="Fixed"
        )
        b2 = ax.bar(
            [i + width / 2 for i in x],
            adapt_means,
            width,
            yerr=adapt_stds,
            capsize=4,
            label="Adaptive",
        )

        ax.set_xticks(x)
        ax.set_xticklabels(scenarios)
        ax.set_ylabel(ylabel)
        ax.set_title(title, pad=26)
        ax.margins(y=0.22)
        ax.legend(ncol=2, loc="lower center", bbox_to_anchor=(0.5, 1.02), frameon=False)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        for bars in (b1, b2):
            ax.bar_label(bars, fmt=fmt, padding=3, fontsize=8)

        fig.tight_layout()
        fig.savefig(out_dir / filename, dpi=180, facecolor="white")
        plt.close(fig)

    save_grouped_bar(
        "avg_waiting_time_s",
        "Seconds (s)",
        "Average Waiting Time: Fixed vs Adaptive",
        "waiting_time_comparison.png",
    )
    save_grouped_bar(
        "throughput_veh_per_hour",
        "Vehicles / hour",
        "Throughput: Fixed vs Adaptive",
        "throughput_comparison.png",
    )
    save_grouped_bar(
        "avg_travel_time_s",
        "Seconds (s)",
        "Average Travel Time: Fixed vs Adaptive",
        "travel_time_comparison.png",
    )
    save_grouped_bar(
        "avg_time_loss_s",
        "Seconds (s)",
        "Average Time Loss: Fixed vs Adaptive",
        "time_loss_comparison.png",
    )
    save_grouped_bar(
        "avg_stops",
        "Stops / vehicle",
        "Average Stops per Vehicle: Fixed vs Adaptive",
        "stops_comparison.png",
        fmt="%.2f",
    )
    save_grouped_bar(
        "avg_speed_ms",
        "m/s",
        "Average Speed: Fixed vs Adaptive",
        "speed_comparison.png",
        fmt="%.2f",
    )
    if all((s, "avg_queue_length") in lookup for s in scenarios):
        save_grouped_bar(
            "avg_queue_length",
            "Vehicles / junction",
            "Average Queue Length: Fixed vs Adaptive",
            "queue_length_comparison.png",
            fmt="%.2f",
        )

    sc_lat = list(sys_metrics["e2e_latency_by_scenario"].keys())
    if sc_lat:
        avgs = [sys_metrics["e2e_latency_by_scenario"][s]["avg_ms"] for s in sc_lat]
        maxs = [sys_metrics["e2e_latency_by_scenario"][s]["max_ms"] for s in sc_lat]
        x = list(range(len(sc_lat)))
        width = 0.36
        fig, ax = plt.subplots(figsize=(8, 4.6))
        b1 = ax.bar([i - width / 2 for i in x], avgs, width, label="Avg E2E Latency")
        b2 = ax.bar([i + width / 2 for i in x], maxs, width, label="Max E2E Latency")
        ax.set_xticks(x)
        ax.set_xticklabels(sc_lat)
        ax.set_ylabel("Milliseconds (ms)")
        ax.set_title("End-to-End Control Latency by Scenario (Adaptive)", pad=26)
        ax.margins(y=0.22)
        ax.legend(ncol=2, loc="lower center", bbox_to_anchor=(0.5, 1.02), frameon=False)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        for bars in (b1, b2):
            ax.bar_label(bars, fmt="%.0f", padding=3, fontsize=8)
        fig.tight_layout()
        fig.savefig(out_dir / "e2e_latency_by_scenario.png", dpi=180, facecolor="white")
        plt.close(fig)

    print(f"[INFO] Charts saved under: {out_dir}")


def merge_queue_csv(rows: list[dict], queue_csv: Path) -> None:
    if not queue_csv.exists():
        print(f"[WARN] Queue CSV not found, skipping: {queue_csv}")
        return
    by_run_id: dict[str, dict] = {}
    with queue_csv.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            by_run_id[row["run_id"]] = row
    for row in rows:
        q = by_run_id.get(row["run_id"])
        if q:
            row["avg_queue_length"] = q["avg_queue_length"]
            row["max_queue_length"] = q["max_queue_length"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Merge and analyze SUMO experiment CSV outputs.")
    parser.add_argument("--inputs", nargs="+", required=True)
    parser.add_argument("--queue-csv", default=None)
    parser.add_argument("--out-dir", default="results")
    parser.add_argument("--expected-windows", type=int, default=720)
    parser.add_argument("--junctions", type=int, default=6)
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    rows = load_and_merge_csvs([Path(p) for p in args.inputs])
    if not rows:
        raise SystemExit("[ERROR] No rows loaded from provided CSV inputs.")
    if len(rows) != 18:
        print(f"[WARN] Expected 18 runs, loaded {len(rows)}.")

    if args.queue_csv:
        merge_queue_csv(rows, Path(args.queue_csv))

    merged_csv = out_dir / "all_18_run_summaries.csv"
    comp_csv = out_dir / "comparison_summary.csv"
    sys_json = out_dir / "system_metrics.json"
    report_md = out_dir / "comparison_report.md"

    save_merged_csv(rows, merged_csv)
    comp_rows, sys_metrics = compute_comparison(rows, args.expected_windows, args.junctions)
    if not comp_rows:
        raise SystemExit("[ERROR] Could not pair fixed vs adaptive runs from inputs.")

    with comp_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(comp_rows[0].keys()))
        writer.writeheader()
        writer.writerows(comp_rows)

    sys_json.write_text(json.dumps(sys_metrics, indent=2), encoding="utf-8")
    write_markdown_report(comp_rows, sys_metrics, report_md)
    generate_figures(comp_rows, sys_metrics, out_dir / "figures")

    print(f"[DONE] Merged runs: {len(rows)} -> {merged_csv}")
    print(f"[DONE] Comparison CSV: {comp_csv}")
    print(f"[DONE] Report Markdown: {report_md}")
    print(f"[DONE] System metrics: {sys_json}")


if __name__ == "__main__":
    main()