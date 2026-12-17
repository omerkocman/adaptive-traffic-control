CREATE DATABASE IF NOT EXISTS traffic;

CREATE TABLE IF NOT EXISTS traffic.windowed_metrics (
    recorded_at DateTime64(3, 'UTC'),
    window_start String,
    window_end String,
    junction_code LowCardinality(String),
    junction_name String,
    tl_id String,
    lat Float64,
    lon Float64,
    scenario LowCardinality(String),
    seed Int32,
    control_mode LowCardinality(String),
    active_plan LowCardinality(String),
    sim_time Float64,
    loop_cycle Int32,
    avg_queue_length Float64,
    max_queue_length Int32,
    avg_main_queue Float64,
    avg_side_queue Float64,
    avg_waiting_time Float64,
    avg_speed Float64,
    avg_lane_occupancy Float64,
    avg_vehicle_count Float64,
    total_arrived Int32,
    records_in_window Int32,
    records_per_second Float64,
    source_event_ts_ms Int64,
    processed_ts_ms Int64,
    spark_latency_ms Int64
) ENGINE = MergeTree()
ORDER BY (junction_code, recorded_at);

CREATE TABLE IF NOT EXISTS traffic.control_events (
    applied_at DateTime64(3, 'UTC'),
    junction_code LowCardinality(String),
    junction_name String,
    tl_id String,
    scenario LowCardinality(String),
    seed Int32,
    control_mode LowCardinality(String),
    sim_time Float64,
    loop_cycle Int32,
    previous_plan LowCardinality(String),
    applied_plan LowCardinality(String),
    density_level LowCardinality(String),
    reason String,
    source_event_ts_ms Int64,
    decision_ts_ms Int64,
    applied_ts_ms Int64,
    end_to_end_latency_ms Int64
) ENGINE = MergeTree()
ORDER BY (junction_code, applied_at);
