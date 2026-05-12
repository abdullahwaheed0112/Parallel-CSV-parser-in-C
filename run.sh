#!/usr/bin/env bash
# run.sh — IoT Sensor Pipeline Orchestrator
# Accepts: -i <input_dir> -o <output_dir> -n <threads> -c (clean) -h (help)

set -euo pipefail

# ── Constants ────────────────────────────────────────────────────────────────
FIFO_PATH="/tmp/pipeline_fifo"
SHM_NAME="/pipeline_shm"
PID_FILE="dispatcher.pid"
DISPATCHER="./newdispatcher"

# ── Defaults ─────────────────────────────────────────────────────────────────
INPUT_DIR="./data"
OUTPUT_DIR="./output"
N_THREADS=2
DO_CLEAN=0

# ─────────────────────────────────────────────────────────────────────────────
# FUNCTION 1: print_help
# ─────────────────────────────────────────────────────────────────────────────
print_help() {
    cat <<EOF
Usage: $0 [OPTIONS]

Options:
  -i <input_dir>   Directory containing .csv files  (default: .)
  -o <output_dir>  Directory for output reports      (default: ./output)
  -n <threads>     Number of worker threads          (default: 2)
  -c               Clean build artifacts before run
  -h               Show this help message
EOF
}

# ─────────────────────────────────────────────────────────────────────────────
# FUNCTION 2: check_dependencies
# ─────────────────────────────────────────────────────────────────────────────
check_dependencies() {
    local missing=0

    for tool in gcc g++ make; do
        if ! command -v "$tool" &>/dev/null; then
            echo "[run.sh] ERROR: '$tool' is not installed" >&2
            missing=1
        fi
    done

    # Arithmetic expansion: fail if any tool was missing
    if (( missing > 0 )); then
        echo "[run.sh] Please install the missing tools and retry." >&2
        exit 1
    fi

    # Verify at least one .csv file exists in input directory
    local csv_count
    csv_count=$(find "$INPUT_DIR" -maxdepth 1 -name "*.csv" | wc -l)
    if (( csv_count == 0 )); then
        echo "[run.sh] ERROR: no .csv files found in '$INPUT_DIR'" >&2
        exit 1
    fi

    echo "[run.sh] Found ${csv_count} CSV file(s) in '${INPUT_DIR}'"
}

# ─────────────────────────────────────────────────────────────────────────────
# FUNCTION 3: build_project
# ─────────────────────────────────────────────────────────────────────────────
build_project() {
    if (( DO_CLEAN )); then
        echo "[run.sh] Cleaning build artifacts..."
        make clean 2>/dev/null || true
    fi

    echo "[run.sh] Building project..."
    if ! make; then
        echo "[run.sh] ERROR: make failed — fix build errors and retry." >&2
        exit 1
    fi
    echo "[run.sh] Build successful."
}

# ─────────────────────────────────────────────────────────────────────────────
# FUNCTION 4: print_summary
# ─────────────────────────────────────────────────────────────────────────────
print_summary() {
    local exit_status="$1"
    local start_time="$2"
    local end_time
    end_time=$(date +%s)

    # Arithmetic expansion for runtime
    local runtime=$(( end_time - start_time ))

    # Count total records from report.csv (sum of reading_count column)
    local total_records=0
    if [[ -f "${OUTPUT_DIR}/report.csv" ]]; then
        # Loop over each data line (skip header), accumulate reading_count (col 2)
        while IFS=',' read -r _ count _rest; do
            if [[ "$count" =~ ^[0-9]+$ ]]; then
                total_records=$(( total_records + count ))
            fi
        done < "${OUTPUT_DIR}/report.csv"
    else
        echo "[run.sh] WARNING: report.csv not found in '${OUTPUT_DIR}'" >&2
    fi

    echo ""
    echo "══════════════════════════════════════════"
    echo "  Pipeline Summary"
    echo "══════════════════════════════════════════"
    echo "  Total runtime      : ${runtime}s"
    echo "  Records processed  : ${total_records}"
    echo "  Dispatcher exit    : ${exit_status}"
    echo "══════════════════════════════════════════"
}

# ─────────────────────────────────────────────────────────────────────────────
# TRAP — runs on EXIT, INT, TERM
# ─────────────────────────────────────────────────────────────────────────────
DISPATCHER_PID=""

cleanup_trap() {
    local sig="$1"

    case "$sig" in
        INT)  echo "[run.sh] Caught SIGINT  — shutting down..." >&2 ;;
        TERM) echo "[run.sh] Caught SIGTERM — shutting down..." >&2 ;;
        EXIT) ;;  # normal exit; no message needed
    esac

    if [[ -n "$DISPATCHER_PID" ]] && kill -0 "$DISPATCHER_PID" 2>/dev/null; then
        echo "[run.sh] Sending SIGTERM to dispatcher (PID=${DISPATCHER_PID})" >&2
        kill -TERM "$DISPATCHER_PID" 2>/dev/null || true
        wait "$DISPATCHER_PID" 2>/dev/null || true
    fi

    if [[ -f "$PID_FILE" ]]; then
        rm -f "$PID_FILE"
        echo "[run.sh] Removed PID file." >&2
    fi
}

trap 'cleanup_trap EXIT' EXIT
trap 'cleanup_trap INT'  INT
trap 'cleanup_trap TERM' TERM

# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

# Parse options with getopts
while getopts ":i:o:n:ch" opt; do
    case "$opt" in
        i) INPUT_DIR="$OPTARG"  ;;
        o) OUTPUT_DIR="$OPTARG" ;;
        n) N_THREADS="$OPTARG"  ;;
        c) DO_CLEAN=1           ;;
        h) print_help; exit 0   ;;
        :) echo "[run.sh] ERROR: option -${OPTARG} requires an argument." >&2
           print_help; exit 1   ;;
        ?) echo "[run.sh] ERROR: unknown option -${OPTARG}." >&2
           print_help; exit 1   ;;
    esac
done

# Validate N_THREADS is a positive integer
if ! [[ "$N_THREADS" =~ ^[1-9][0-9]*$ ]]; then
    echo "[run.sh] ERROR: -n must be a positive integer, got '${N_THREADS}'" >&2
    exit 1
fi

mkdir -p "$OUTPUT_DIR" logs

check_dependencies
build_project

START_TIME=$(date +%s)

echo "[run.sh] Launching dispatcher (N=${N_THREADS}, input='${INPUT_DIR}', output='${OUTPUT_DIR}')..."

"$DISPATCHER" "$INPUT_DIR" "$OUTPUT_DIR" "$N_THREADS" "$FIFO_PATH" "$SHM_NAME" &
DISPATCHER_PID=$!

# Write PID file
echo "$DISPATCHER_PID" > "$PID_FILE"
echo "[run.sh] Dispatcher PID=${DISPATCHER_PID} written to ${PID_FILE}"

# Wait for dispatcher to finish and capture its exit status
DISPATCHER_EXIT=0
wait "$DISPATCHER_PID" || DISPATCHER_EXIT=$?

# Clear PID since process is done (trap won't try to kill it again)
DISPATCHER_PID=""

print_summary "$DISPATCHER_EXIT" "$START_TIME"

exit "$DISPATCHER_EXIT"
