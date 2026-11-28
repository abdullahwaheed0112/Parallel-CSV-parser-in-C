# Parallel CSV Parser: a multi-process sensor pipeline in C and C++

**Found and fixed a bug that silently dropped half the input: 486,478 of 1,000,000 records processed before, all of them after.**

| | |
|---|---|
| **Problem** | Aggregate sensor readings fast using cooperating processes. On a 1,000,000-row file the pipeline lost data and invented devices that did not exist. |
| **Solution** | Four processes talking over a FIFO, shared memory, semaphores and signals. The fix reads each pipe message completely instead of assuming one `read()` returns it all. |
| **Result** | **Counts, sums and averages match an independent Python calculation for 1, 2, 4 and 8 threads**, in about 0.3 to 0.6 s on WSL2. |
| **My role** | Group project. I wrote the ingester and reporter; the later pipe fix is in a teammate's processor. |

![Records processed before and after the fix](docs/images/records_processed.png)

## Problem

IoT devices produce many small readings, and a monitoring job needs per-device totals, averages and a count of unusual readings, fast. The assignment behind this project was to build that as cooperating processes using POSIX inter-process communication (FIFO, shared memory, semaphores, signals) rather than as one program, and to feed the aggregation with multiple worker threads.

## Data

Input is headerless CSV, one reading per line:

```
device_id,timestamp,value
SensorA,1715001001,20.5
```

- `data/sensor_data.csv`: a 20-row sample, 4 devices (SensorA to SensorD), 5 readings each. Hand-made for the assignment; not from a public dataset, so there is no licence to cite.
- The large test input is the same 20 rows repeated 50,000 times (1,000,000 rows, 250,000 per device, about 24 MB) with timestamps shifted by 60 s per repetition. It is **not** in the repository: recreate it with `python scripts/generate_data.py --crlf` (verified byte-identical to the file used during development, MD5 `86b076cf94cb9dd87c890c9a86e0210c`).
- Because the large file is one small pattern repeated, it measures throughput and correctness of the plumbing, not the behaviour on realistic sensor streams.
- Every `.csv` in the input folder is merged, so putting several copies of one file in the folder multiplies the counts.

## Architecture

![Architecture](report/architecture.png)

```
run.sh -> newdispatcher
            ├── ingester   reads CSV files, cuts them into <= 64 KB chunks on line boundaries, writes them to a FIFO
            ├── processor  one reader thread fills a bounded queue; N worker threads parse and aggregate
            └── reporter   reads the shared-memory result, writes report.txt and report.csv
```

| Resource | Purpose |
|---|---|
| Named FIFO | ingester to processor chunk transfer (12-byte header, then the data) |
| POSIX shared memory | processor to reporter aggregation table |
| Named POSIX semaphore | processor tells reporter that the table is ready |
| `SIGUSR1` | reporter tells the dispatcher that the report files are written |

Anomaly rule (in `processor.cpp`): a reading is an anomaly if its value is greater than twice the running average of that device **before** the reading is added.

## Results

Measured on WSL2 (Ubuntu 26.04, gcc 15.2) with the 1,000,000-row input, compared with a sequential Python reference (`reading_count`, `sum`, `average`, `anomaly_count` per device, same anomaly rule, file order).

| Check | Result |
|---|---|
| Counts, sums, averages vs reference, 1, 2, 4 and 8 threads | identical |
| Same output as the reference, 20 runs each | 1 thread: 20/20; 8 threads: 19/20 (see below) |
| Wall time (one run each, includes build check and process start) | 1 thread 0.31 s, 2 threads 0.29 s, 4 threads 0.38 s, 8 threads 0.61 s |
| Build with AddressSanitizer and UBSan, 4 threads | no memory or undefined-behaviour reports |

Reading the table:
- **Threads do not speed this input up.** The likely reason (not profiled) is that one ingester and one reader feed the workers and aggregation takes one mutex for every row. These are single runs on a laptop VM, so differences of a few tenths of a second are noise.
- **The anomaly count is not deterministic with more than one worker.** The rule depends on the order readings arrive, and workers take chunks in whatever order they win the queue. In 1 of 20 runs at 8 threads SensorA reported 3 anomalies instead of 5; counts, sums and averages were unaffected. With 1 worker it is deterministic.

### A bug found while testing

Before this repository was cleaned up, the first test on the 1,000,000-row file with 1 worker processed only **486,478 records** and the report listed made-up devices such as `nsorD` and `rA`. Cause: `processor.cpp` read each chunk header and body with a single `read()` on the FIFO, but a read on a pipe can return fewer bytes than asked for, so the remainder was parsed as the next header. The fix (`read_full()`, a read loop) is one commit and after it the results above hold. The original small sample (20 rows) never triggered it, which is why it had gone unnoticed.

## Key insights

- Chunking on line boundaries in the ingester is correct: no row was split or lost on the sending side; the loss was on the receiving side.
- Pipe reads must be looped. Any protocol with a header followed by a body over a FIFO needs a "read exactly N bytes" helper.
- An order-dependent statistic (anomaly against a running average) cannot be both parallel and exactly reproducible; a per-device ordered pass or a fixed baseline would fix that.

## Limitations and future work

- Linux only (POSIX shared memory, named semaphores, FIFOs). Not tested on macOS.
- Unit tests do not exist; correctness is shown by the reference comparison above, run by hand.
- Only one input pattern was tested, and no malformed rows (missing columns, non-numeric values, more than 512 devices, device ids over 63 characters).
- The anomaly rule is non-reproducible with several workers (above).
- No throughput comparison against a single-process program, so no parallel speed-up is claimed.

## Install and run

Needs `gcc`, `g++`, `make` and a Linux shell (tested on Ubuntu 26.04 under WSL2). No third-party libraries. Python 3 only for the data generator.

```bash
git clone https://github.com/abdullahwaheed0112/Parallel-CSV-parser-in-C.git
cd Parallel-CSV-parser-in-C
python3 scripts/generate_data.py --crlf --out big/large.csv   # optional 24 MB test input
./run.sh -i data -o output -n 4                                # the 20-row sample; reports in output/
./run.sh -i big  -o output -n 4                                # the large input, well under a second
```

`run.sh` flags: `-i` input folder, `-o` output folder, `-n` worker threads (default 2), `-c` clean first, `-h` help. Outputs: `output/report.txt` (table) and `output/report.csv` (`device_id,reading_count,sum,average,anomaly_count`). Per-process logs go to `logs/`. Expected output for the sample: 5 readings per device, anomalies 1/1/0/1 for SensorA/B/C/D.

## Project structure

```
src/
  ingester.c        CSV files -> FIFO chunks
  processor.cpp     FIFO -> bounded queue -> worker threads -> shared memory
  reporter.c        shared memory -> report.txt, report.csv
  newdispatcher.cpp starts and supervises the three processes, owns the IPC objects
scripts/generate_data.py   recreates the large input
data/sensor_data.csv       20-row sample
report/architecture.png    architecture diagram
docs/images/               results chart
run.sh, Makefile           build and launch
```

## Tech stack

C99 and C++11, POSIX IPC (FIFO, `shm_open`, named semaphores, signals), pthreads, GNU Make, Bash; Python 3 for the data generator.

## My role

Group project. I wrote the **ingester** (`src/ingester.c`) and the **reporter** (`src/reporter.c`). The processor and the dispatcher were written by teammates, and the repository's original history (one commit, `72a0e4c`, by Fireguy1) is preserved unchanged.

My work after the original submission: removing build artefacts, logs, editor lock files and 14 duplicate data files; adding the data generator, `.gitattributes` and this README; the reference comparison and sanitizer run; and the `read_full()` fix in `processor.cpp`, which is in a teammate's component.

## Licence and contact

No licence file is included (none in the original repository). Contact: [github.com/abdullahwaheed0112](https://github.com/abdullahwaheed0112).
