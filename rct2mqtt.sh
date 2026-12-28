#!/bin/bash
#
# rct2mqtt.sh - cron entry point for reading RCT power storage values -> MQTT.
#
# The actual work is done by rct2mqtt.py (Python stdlib only, no rctclient
# package needed on the target machine). This wrapper adds:
#   - a hard overall timeout (backstop against any unforeseen hang)
#   - log redirection so cron never mails output or leaves zombies
#
# The Python script itself already has per-connection/per-read timeouts and
# a flock-based single-instance lock, so overlapping cron runs are impossible.
#
# Cron example (every 5 minutes):
#   */5 * * * * /path/to/rct2mqtt/rct2mqtt.sh
#
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Optional configuration file (copy rct2mqtt.env.example to rct2mqtt.env and
# fill in your RCT device and MQTT broker settings). This file is gitignored.
CONFIG_FILE="${CONFIG_FILE:-$SCRIPT_DIR/rct2mqtt.env}"
if [ -f "$CONFIG_FILE" ]; then
    set -a          # export all variables read from the config file
    # shellcheck source=/dev/null
    . "$CONFIG_FILE"
    set +a
fi

# Override via environment if python3 lives elsewhere on the target machine
PYTHON="${PYTHON:-/usr/bin/python3}"
LOG_FILE="${LOG_FILE:-$SCRIPT_DIR/rct2mqtt.log}"

# 900 s = hard backstop; the Python script's internal timeouts bound a run
# to well below this in all normal cases.
exec timeout --signal=KILL 900 "$PYTHON" "$SCRIPT_DIR/rct2mqtt.py" >> "$LOG_FILE" 2>&1
