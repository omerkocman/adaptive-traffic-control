# Adaptive Traffic Signal Control System

A real-time, big-data-driven, threshold-based adaptive traffic signal control prototype built with **Eclipse SUMO**, **Apache Kafka**, **Apache Spark Structured Streaming**, **ClickHouse**, **Grafana**, and **Docker Compose**.

The system monitors connected signalized intersections on a real urban road network (OpenStreetMap), computes windowed traffic indicators in near real time, and dynamically selects predefined static signal plans using deterministic threshold, consecutive-window, hysteresis, and cooldown rules (**no machine learning or reinforcement learning**).

---

## System Architecture

```text
OpenStreetMap -> SUMO (Headless TraCI)
                   |  ^
      Telemetry    |  |  Non-blocking plan updates (TraCI)
                   v  |
        Python Kafka Producer (TraCI Bridge)
                   |  ^
    raw.telemetry  |  |  control.commands
                   v  |
             Apache Kafka (KRaft)
              |                ^
              v                |
  Spark Structured Streaming   |   Threshold Decision Engine
  (Windowed Analytics ONLY) ---+-> (Hysteresis + Cooldown)
              |
              | metrics.windowed & control.applied
              v
      ClickHouse Sink -> ClickHouse -> Grafana Live Dashboard
```

### Key Architectural Principles
* **Strict Layer Separation:** Spark Structured Streaming performs only windowed analytics (`traffic.metrics.windowed`). Signal control decisions are isolated in `services/decision_engine/`.
* **Zero ML / RL:** All signal plan transitions are driven purely by measurable indicators (`avg_queue_length`, `avg_waiting_time`, `avg_speed`, `avg_lane_occupancy`, `avg_main_queue`, `avg_side_queue`) configured in YAML.
* **Network-Independent Modularity:** Junction IDs, coordinates, signal plans, scenario flows, lane closures, and thresholds live in `config/*.yaml` and `.env` rather than hardcoded inside application code.
* **Closed-Loop Latency Measurement:** Every control transition records `source_event_ts_ms`, `decision_ts_ms`, `applied_ts_ms`, and `end_to_end_latency_ms` in ClickHouse.

---

## Repository Structure

```text
adaptive-traffic-control/
├── .env.example                             # Environment and topic template
├── .gitignore                               # Python, .env, and runtime ignores
├── docker-compose.yml                       # Single-command full stack orchestration
├── requirements.txt                         # Local helper dependencies (.venv)
├── README.md                                # Project documentation
├── config/
│   ├── junctions.yaml                       # Controlled corridor (K1-K3), coordinates, static plans
│   ├── scenarios.yaml                       # Modular route, flow, and lane-closure definitions
│   └── thresholds.yaml                      # Spark windowing, density thresholds, hysteresis, cooldown
├── sumo/
│   ├── Dockerfile                           # Headless Eclipse SUMO 1.29.0 TraCI container
│   ├── entrypoint.sh                        # Container startup script
│   ├── network_inspector.py                 # Inspects signalized junctions and corridor links
│   ├── tls_plan_builder.py                  # Generates static fixed and adaptive TLS plans
│   ├── scenario_builder.py                  # Generates repeatable scenario .rou.xml and .sumocfg
│   ├── network/
│   │   ├── osm.net.xml.gz                   # Real Berlin OSM road network (Ebertstrasse corridor)
│   │   └── tls_plans.add.xml                # Generated static TLS plans (fixed + adaptive)
│   └── scenarios/
│       ├── normal/                          # S1: Balanced baseline traffic flow (1200s)
│       ├── surge/                           # S2: Main arterial peak demand surge (240-840s)
│       └── bottleneck/                      # S3: Heavy side-street inflow + single-lane closure
├── services/
│   ├── producer/                            # SUMO TraCI bridge -> Kafka producer + command actuator
│   ├── spark_processor/                     # Spark Structured Streaming windowed analytics job
│   └── decision_engine/                     # Threshold, consecutive-window, hysteresis & cooldown engine
└── infrastructure/
    ├── clickhouse/
    │   ├── init.sql                         # MergeTree schemas (windowed_metrics, control_events)
    │   ├── sink.py                          # Kafka -> ClickHouse HTTP JSONEachRow ingestion service
    │   ├── Dockerfile
    │   └── requirements.txt
    └── grafana/
        ├── provisioning/                    # Auto-provisioned ClickHouse datasource & dashboard provider
        └── dashboards/
            └── traffic_dashboard.json       # Live dashboard (K1-K3 status, Geomap, metrics, timeline)
```

---

## Road Network, Corridor & Scenarios

* **Map Source:** OpenStreetMap urban network in central Berlin (`sumo/network/osm.net.xml.gz`, 82 normal road edges, 7 traffic light controllers).
* **Controlled Corridor (3 Connected Signalized Intersections along Ebertstrasse):**
  * **K1** (`GS_cluster_1348697004_1447899974`) — Ebertstrasse / Dorotheenstrasse
  * **K2** (`GS_cluster_26870674_26873454_3463621768_3463621770`) — Ebertstrasse / Strasse des 17. Juni (~165 m from K1)
  * **K3** (`GS_cluster_25661285_26870585`) — Ebertstrasse / Behrenstrasse (~170 m from K2)
* **Static Predefined Signal Plans (`type="static"`):**
  * `fixed_default` (30s main / 30s side) — Fixed-time experimental baseline (all 7 traffic lights forced to `static`).
  * `plan_low` (30s main / 30s side) — Low-density adaptive plan (identical to baseline).
  * `plan_medium` (42s main / 24s side) — Moderate arterial priority.
  * `plan_high_main` (54s main / 18s side) — High arterial congestion clearance.
  * `plan_high_side` (20s main / 48s side) — High cross-street congestion clearance.
* **Traffic Scenarios (1200s each, reproducible with `--seed`):**
  1. `normal` — Steady, balanced traffic across the corridor and background city streets.
  2. `surge` — Peak demand wave along Ebertstrasse during `240–840s`, followed by recovery.
  3. `bottleneck` — Heavy side-street inflow from Strasse des 17. Juni and Behrenstrasse plus a single-lane closure (`154041920_0`) between K3 and K2 during `240–840s`.

---

## Kafka Topics

| Topic Name | Producer | Consumer(s) | Description |
| :--- | :--- | :--- | :--- |
| `traffic.raw.telemetry` | `producer` | `spark-processor` | Per-second junction telemetry from SUMO (`event_ts_ms`, queues, wait, speed, occupancy) |
| `traffic.metrics.windowed` | `spark-processor` | `decision-engine`, `clickhouse-sink` | 5-second event-time windowed junction analytics and `records_per_second` |
| `traffic.control.commands` | `decision-engine` | `producer` | Selected static signal plan changes (`target_plan`, `density_level`, `reason`) |
| `traffic.control.applied` | `producer` | `clickhouse-sink` | Confirmed TraCI plan switches with measured `end_to_end_latency_ms` |

---

## Quick Start (Docker Compose)

### Prerequisites
* Docker Engine / Docker Desktop with Docker Compose v2.

### 1. Configure environment
Copy the template file:
```bash
cp .env.example .env
```
*(Optional: edit `.env` to switch `SCENARIO=normal|surge|bottleneck`, `CONTROL_MODE=adaptive|fixed`, `SUMO_SEED=42`, `STEP_DELAY_MS=200`, or `LOOP_SIMULATION=true|false`.)*

### 2. Start the full stack
```bash
docker compose up -d --build
```
This starts all services in order: `kafka` -> `kafka-init` -> `sumo` + `producer` + `spark-processor` + `decision-engine` + `clickhouse` + `clickhouse-sink` + `grafana`.

### 3. Open the Live Grafana Dashboard
* URL: `http://localhost:3001` *(configurable via `GRAFANA_PORT` in `.env`)*
* Default login: `admin` / `admin`
* Navigate to **Dashboards -> Traffic Control -> Adaptive Traffic Signal Control - Live Monitor**.

### 4. Inspect Service Logs
```bash
docker logs -f traffic-producer
docker logs -f traffic-decision
docker logs -f traffic-clickhouse-sink
```

### 5. Stop the stack
```bash
docker compose down
```
*(Use `docker compose down -v` to also clear stored ClickHouse volumes between fresh demos.)*

---

## Local Development & Visual Inspection (`sumo-gui`)

For local helper scripts and optional visual inspection with `sumo-gui`:

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
```

Useful local commands:
```bash
# Inspect signalized intersections and corridor distances
python sumo/network_inspector.py

# Regenerate static TLS plans after editing config/junctions.yaml
python sumo/tls_plan_builder.py

# Regenerate scenarios after editing config/scenarios.yaml
python sumo/scenario_builder.py

# Watch a scenario visually in sumo-gui (requires local SUMO installation)
sumo-gui -c sumo/scenarios/bottleneck/simulation.sumocfg -g sumo/network/osm.view.xml --seed 42 --delay 100
```

---

## Git Flow & Next Phase

* `main` holds stable, integrated releases merged from `develop`.
* Feature branches branch off and merge into `develop`:
  * `feature/sumo-network` (completed)
  * `feature/kafka-producer` (completed)
  * `feature/spark-streaming` (completed)
  * `feature/decision-engine` (completed)
  * `feature/clickhouse-grafana` (completed)
  * `feature/experiments` *(next)*: automated 3 scenarios x 3+ seeds Fixed-Time vs Adaptive benchmark runner (`experiments/run_experiments.py`) and percentage-improvement analysis/charts (`experiments/analyze_results.py`).

---

## Third-Party Libraries & Data Sources

* **Map Data:** OpenStreetMap contributors (converted via SUMO `netconvert` / `osmWebWizard`)
* **Simulation:** Eclipse SUMO & TraCI (`eclipse-sumo`, `traci`)
* **Streaming & Processing:** Apache Kafka (`3.8.1`), Apache Spark Structured Streaming (`3.5.3`), `spark-sql-kafka-0-10_2.12`, `kafka-python-ng`
* **Storage & Visualization:** ClickHouse (`24.8`), Grafana (`11.2.0`), `grafana-clickhouse-datasource`
* **Configuration:** PyYAML
