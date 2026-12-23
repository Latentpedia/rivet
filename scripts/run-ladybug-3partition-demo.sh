#!/usr/bin/env bash
# 3-partition LadybugDB + SQLite graph demo for Rivet v3.
#
# Subcommands:
#   ./scripts/run-ladybug-3partition-demo.sh [kcore|wcc] [k]      # Run demo (default: kcore 2)
#   ./scripts/run-ladybug-3partition-demo.sh local [kcore|wcc] [k] # Run local 3-partition SQLite<->.lbdb demo
#   ./scripts/run-ladybug-3partition-demo.sh start-engines        # Manually start 3 rivet-engine copies
#   ./scripts/run-ladybug-3partition-demo.sh build                # Build release binaries
#
# Environment overrides:
#   LADYBUG_DEMO_DIR   Directory for p0/p1/p2 SQLite + .lbdb files (default: /tmp/rivet-ladybug-3p)
#   RIVET_ENDPOINTS    Comma-separated engine URLs (default: http://127.0.0.1:6420,http://127.0.0.1:6421,http://127.0.0.1:6422)
#   RUST_LOG           Log level for rivet-engine (default: info)

set -euo pipefail
cd "$(dirname "$0")/.."

CARGO_BIN="${CARGO:-/home/ubuntu/.cargo/bin/cargo}"
TOOLCHAIN="+1.100.1-x86_64-unknown-linux-gnu"
DEMO_DIR="${LADYBUG_DEMO_DIR:-/tmp/rivet-ladybug-3p}"
ENGINE_BIN="$PWD/target/release/rivet-engine"
DEMO_BIN="$PWD/target/release/example-ladybug-graph"

PORTS=(6420 6421 6422)
ENGINE_PIDS=()

cleanup() {
	for pid in "${ENGINE_PIDS[@]:-}"; do
		if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
			echo "stopping rivet-engine pid=$pid" >&2
			kill "$pid" 2>/dev/null || true
		fi
	done
}
trap cleanup EXIT INT TERM

build_demo() {
	echo "building example-ladybug-graph (--release)..." >&2
	"$CARGO_BIN" "$TOOLCHAIN" build --release -p example-ladybug-graph
}

build_engine() {
	echo "building rivet-engine (--release)..." >&2
	"$CARGO_BIN" "$TOOLCHAIN" build --release -p rivet-engine
}

start_engines() {
	if [ ! -x "$ENGINE_BIN" ]; then
		build_engine
	fi
	mkdir -p "$DEMO_DIR/engines"
	for i in 0 1 2; do
		port="${PORTS[$i]}"
		edir="$DEMO_DIR/engines/node-$i"
		mkdir -p "$edir/data" "$edir/logs"
		cat > "$edir/config.json" <<EOF
{
  "api_public": { "host": "127.0.0.1", "port": $port },
  "api_peer": { "host": "127.0.0.1", "port": $((port + 100)) },
  "pegboard": { "host": "127.0.0.1", "port": $((port + 200)) },
  "rocksdb": { "path": "$edir/data" }
}
EOF
		echo "starting rivet-engine #$i on http://127.0.0.1:$port (logs: $edir/logs/engine.log)..." >&2
		RUST_LOG="${RUST_LOG:-info}" "$ENGINE_BIN" --config "$edir/config.json" \
			>"$edir/logs/engine.log" 2>&1 &
		ENGINE_PIDS+=("$!")
	done

	echo "3 rivet-engine copies launched (PIDs: ${ENGINE_PIDS[*]})." >&2
	echo "Run in another terminal:" >&2
	echo "  RIVET_ENDPOINTS=http://127.0.0.1:6420,http://127.0.0.1:6421,http://127.0.0.1:6422 $0 run kcore 2" >&2
	echo "Press Ctrl-C to stop all 3 engines." >&2
	wait
}

run_demo() {
	local algo="${1:-kcore}"
	local k="${2:-2}"
	if [ ! -x "$DEMO_BIN" ]; then
		build_demo
	fi
	rm -rf "$DEMO_DIR"
	mkdir -p "$DEMO_DIR"
	LADYBUG_DEMO_DIR="$DEMO_DIR" \
	RIVET_ENDPOINTS="${RIVET_ENDPOINTS:-}" \
		"$DEMO_BIN" "$algo" "$k"
}

cmd="${1:-kcore}"
case "$cmd" in
	build)
		build_demo
		;;
	start-engines)
		start_engines
		;;
	local|run)
		shift || true
		run_demo "${1:-kcore}" "${2:-2}"
		;;
	kcore|k-core|wcc|WCC)
		run_demo "$cmd" "${2:-2}"
		;;
	-h|--help|help)
		sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'
		;;
	*)
		echo "unknown command '$cmd' (expected: build, start-engines, run, local, kcore, wcc)" >&2
		exit 1
		;;
esac
