# IoT Sensor Pipeline

A multi-process, multi-threaded CSV processing pipeline built in C/C++ using POSIX IPC.

## Architecture

```
run.sh
  └── newdispatcher
        ├── ingester    — scans input dir, sends CSV chunks over a FIFO
        ├── processor   — thread pool reads FIFO, aggregates data into shared memory
        └── reporter    — reads shared memory, writes report.txt and report.csv
```

### IPC Used
| Resource | Purpose |
|---|---|
| Named FIFO | ingester → processor data transfer |
| POSIX Shared Memory | processor → reporter aggregation results |
| Named POSIX Semaphore | processor signals reporter when data is ready |
| SIGUSR1 | reporter signals dispatcher when output files are written |

## Files

| File | Language | Role |
|---|---|---|
| `newdispatcher.cpp` | C++ | Orchestrates child processes, manages IPC lifecycle |
| `ingester.c` | C | Reads CSV files, writes chunks to FIFO |
| `processor.cpp` | C++ | Thread pool, aggregates CSV rows, writes shared memory |
| `reporter.c` | C | Reads shared memory, produces output reports |
| `run.sh` | Bash | Build + launch orchestrator |
| `Makefile` | Make | Builds all four binaries |

## Build & Run

```bash
# Build and run in one step
chmod +x run.sh
./run.sh -i <input_dir> -o <output_dir> -n <threads>

# Example — CSV files in current directory, 4 worker threads
./run.sh -i . -o output -n 4

# Clean build
./run.sh -i . -o output -n 4 -c

# Help
./run.sh -h
```

### Manual build
```bash
make
./newdispatcher <input_dir> <output_dir> <N_threads> <fifo_path> <shm_name>
# Example:
./newdispatcher . output 2 /tmp/pipeline_fifo /pipeline_shm
```

## Options (run.sh)

| Flag | Description | Default |
|---|---|---|
| `-i` | Input directory containing `.csv` files | `.` |
| `-o` | Output directory for reports | `./output` |
| `-n` | Number of worker threads in processor | `2` |
| `-c` | Clean build artifacts before building | off |
| `-h` | Print help and exit | — |

## Input Format

CSV files must follow this format (no header row):

```
device_id,timestamp,value
SensorA,1715001001,20.5
SensorB,1715001005,18.0
```

Multiple CSV files in the input directory are all processed together. Rows sharing the same `device_id` across different files are merged into one aggregated entry.

## Output

Two files are written to the output directory:

- **`report.txt`** — human-readable table with device stats
- **`report.csv`** — machine-readable version with columns:
  `device_id, reading_count, sum, average, anomaly_count`

Logs for each child process are written to `logs/` in the working directory.

## Dependencies

- `gcc` / `g++`
- `make`
- POSIX-compliant OS (Linux)
- `-lrt` and `-lpthread` (included in Makefile)
