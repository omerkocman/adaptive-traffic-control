# Adaptive vs Fixed Signal Control — Experiment Comparison

- **Total runs analyzed:** 18
- **Spark window completeness:** 18/18 runs with 720 rows
- **Total teleports:** 0
- **Avg raw ingestion rate (paced at sleep=0.1s):** ~39.92 msg/s
- **Avg window output rate:** ~3.99 rows/s
- **Overall E2E decision latency (adaptive):** avg `967.3 ms`, max `1956 ms`

## Traffic Performance (Mean ± Std across Seeds)

| Scenario | Metric | Fixed | Adaptive | Change (%) |
| --- | --- | --- | --- | --- |
| `normal` | Departed Vehicles | 454.00 ± 0.00 | 454.00 ± 0.00 | 0.00% |
| `normal` | Arrived Vehicles | 381.67 ± 3.79 | 377.33 ± 0.58 | -1.14% |
| `normal` | Unfinished Vehicles | 72.33 ± 3.79 | 76.67 ± 0.58 | +5.99% |
| `normal` | Throughput (veh/h) | 1145.00 ± 11.36 | 1132.00 ± 1.73 | -1.14% |
| `normal` | Avg Waiting Time (s) | 42.04 ± 1.07 | 45.16 ± 0.81 | +7.42% |
| `normal` | Avg Travel Time (s) | 145.85 ± 2.03 | 149.23 ± 1.07 | +2.32% |
| `normal` | Avg Time Loss (s) | 62.11 ± 1.48 | 65.95 ± 0.90 | +6.19% |
| `normal` | Avg Stops per Vehicle | 1.63 ± 0.03 | 1.64 ± 0.06 | +1.02% |
| `normal` | Avg Speed (m/s) | 6.39 ± 0.08 | 6.21 ± 0.06 | -2.76% |
| `normal` | Avg Queue Length (veh/junction) | 2.70 ± 0.04 | 2.95 ± 0.05 | +9.26% |
| `normal` | Peak Max Queue Length (veh) | 21.00 ± 0.00 | 23.00 ± 0.00 | +9.52% |
| `surge_1` | Departed Vehicles | 522.00 ± 1.00 | 541.00 ± 0.00 | +3.64% |
| `surge_1` | Arrived Vehicles | 432.67 ± 0.58 | 468.67 ± 2.31 | +8.32% |
| `surge_1` | Unfinished Vehicles | 89.33 ± 1.53 | 72.33 ± 2.31 | -19.03% |
| `surge_1` | Throughput (veh/h) | 1298.00 ± 1.73 | 1406.00 ± 6.93 | +8.32% |
| `surge_1` | Avg Waiting Time (s) | 49.44 ± 1.02 | 46.33 ± 1.75 | -6.29% |
| `surge_1` | Avg Travel Time (s) | 154.81 ± 0.62 | 153.38 ± 2.24 | -0.93% |
| `surge_1` | Avg Time Loss (s) | 75.02 ± 0.83 | 73.48 ± 2.44 | -2.05% |
| `surge_1` | Avg Stops per Vehicle | 1.82 ± 0.02 | 1.81 ± 0.07 | -0.73% |
| `surge_1` | Avg Speed (m/s) | 5.72 ± 0.03 | 5.76 ± 0.08 | +0.76% |
| `surge_1` | Avg Queue Length (veh/junction) | 3.61 ± 0.11 | 3.50 ± 0.10 | -3.15% |
| `surge_1` | Peak Max Queue Length (veh) | 27.00 ± 0.00 | 23.67 ± 1.53 | -12.35% |
| `surge_2` | Departed Vehicles | 541.00 ± 0.00 | 541.00 ± 0.00 | 0.00% |
| `surge_2` | Arrived Vehicles | 403.00 ± 1.00 | 392.33 ± 2.52 | -2.65% |
| `surge_2` | Unfinished Vehicles | 138.00 ± 1.00 | 148.67 ± 2.52 | +7.73% |
| `surge_2` | Throughput (veh/h) | 1209.00 ± 3.00 | 1177.00 ± 7.55 | -2.65% |
| `surge_2` | Avg Waiting Time (s) | 42.62 ± 0.63 | 45.96 ± 1.24 | +7.82% |
| `surge_2` | Avg Travel Time (s) | 144.92 ± 1.40 | 147.33 ± 1.83 | +1.66% |
| `surge_2` | Avg Time Loss (s) | 64.03 ± 1.06 | 67.27 ± 1.63 | +5.06% |
| `surge_2` | Avg Stops per Vehicle | 1.61 ± 0.04 | 1.64 ± 0.06 | +2.28% |
| `surge_2` | Avg Speed (m/s) | 6.32 ± 0.06 | 6.17 ± 0.08 | -2.32% |
| `surge_2` | Avg Queue Length (veh/junction) | 4.59 ± 0.08 | 5.19 ± 0.09 | +13.06% |
| `surge_2` | Peak Max Queue Length (veh) | 26.67 ± 0.58 | 31.00 ± 0.00 | +16.25% |

> **Note:** `avg_queue_length` and `max_queue_length` are aggregated from ClickHouse `junction_metrics` (per-junction 10 s windows across all 6 adaptive junctions). Because `junction_metrics.avg_waiting_time` sums lane waiting times per junction, per-vehicle waiting time in the table above uses SUMO `tripinfo` (`avg_waiting_time_s`).

## Adaptive Control Latency & Stability

| Scenario | Avg Plan Switches | Avg E2E Latency (ms) | Max E2E Latency (ms) |
| --- | --- | --- | --- |
| `normal` | 92.3 | 922.3 | 1549 |
| `surge_1` | 85.7 | 882.8 | 1434 |
| `surge_2` | 72.0 | 1096.7 | 1956 |
