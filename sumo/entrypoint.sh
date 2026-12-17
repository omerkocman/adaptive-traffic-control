#!/bin/sh
set -eu

SCENARIO="${SCENARIO:-normal}"
SUMO_SEED="${SUMO_SEED:-42}"
SUMO_PORT="${SUMO_PORT:-8813}"

CONFIG_PATH="/app/sumo/scenarios/${SCENARIO}/simulation.sumocfg"
if [ ! -f "$CONFIG_PATH" ]; then
    echo "Scenario config not found: $CONFIG_PATH" >&2
    exit 1
fi

echo "Starting headless SUMO TraCI server (scenario=${SCENARIO}, seed=${SUMO_SEED}, port=${SUMO_PORT})"
exec sumo -c "$CONFIG_PATH" --seed "$SUMO_SEED" --remote-port "$SUMO_PORT" --num-clients 1
