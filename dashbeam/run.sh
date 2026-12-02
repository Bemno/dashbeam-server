#!/bin/sh
set -e
O=/data/options.json

export DASHBEAM_DATA_DIR=/data/dashbeam
export DASHBEAM_DOWNLOAD_DIR="$(jq -r .download_dir "$O")"
export DASHBEAM_DEVICE_NAME="$(jq -r .device_name "$O")"
export DASHBEAM_PAIR_MINUTES="$(jq -r .pair_minutes "$O")"
LEVEL="$(jq -r .log_level "$O")"
export RUST_LOG="$LEVEL,iroh=warn,swarm_discovery=warn,noq_proto=error"
export NO_COLOR=1
export DASHBEAM_WEB_PORT=8765
# Only the Supervisor ingress proxy; the port is otherwise open on the host network.
export DASHBEAM_WEB_ALLOW=172.30.32.2
export DASHBEAM_BROWSE_ROOTS="/share;/media"

set --
[ "$(jq -r .pair "$O")" = "true" ] && set -- --pair

exec /usr/bin/dashbeam-server "$@"
