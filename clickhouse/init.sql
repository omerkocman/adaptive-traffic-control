CREATE TABLE IF NOT EXISTS junction_metrics (
    run_id String,
    scenario String,
    control_mode String,
    seed UInt32,
    junction_id String,
    window_start_sim_time UInt32,
    window_end_sim_time UInt32,
    active_program String,
    avg_vehicle_count Float32,
    avg_queue_length Float32,
    max_queue_length UInt32,
    avg_speed Float32,
    avg_waiting_time Float32,
    avg_occupancy Float32,
    avg_dir1_queue Float32,
    avg_dir2_queue Float32,
    avg_dir1_waiting_time Float32,
    avg_dir2_waiting_time Float32,
    sample_count UInt32,
    latest_produced_at_ms UInt64,
    processed_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
ORDER BY (run_id, junction_id, window_end_sim_time);

CREATE TABLE IF NOT EXISTS control_decisions (
    run_id String,
    scenario String,
    control_mode String,
    seed UInt32,
    junction_id String,
    sim_time UInt32,
    density_level String,
    old_program String,
    new_program String,
    reason String,
    produced_at_ms UInt64,
    decided_at_ms UInt64,
    applied_at_ms UInt64,
    e2e_latency_ms Int64,
    created_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
ORDER BY (run_id, junction_id, sim_time, created_at);