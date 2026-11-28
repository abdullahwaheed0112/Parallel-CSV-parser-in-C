#!/usr/bin/env python3
"""Recreate the large test input by repeating the 20-row sample (byte-identical to the original with --crlf).

The large file used while developing this pipeline was the 20 rows of data/sensor_data.csv repeated
50,000 times (1,000,000 rows, about 24 MB), with every timestamp moved forward by 60 seconds per
repetition and Windows (CRLF) line endings. With --crlf this script reproduces that file byte for byte,
so it does not have to live in git.

    python scripts/generate_data.py --crlf          # writes data/sensor_data_large.csv (1,000,000 rows)
    python scripts/generate_data.py --repeats 5000  # smaller file for a quick test

Expected result for the default size: 250,000 readings for each of SensorA..SensorD.
"""
import argparse
import csv
import io
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sample", default=HERE / "data" / "sensor_data.csv", type=Path, help="the 20-row sample")
    parser.add_argument("--out", default=HERE / "data" / "sensor_data_large.csv", type=Path)
    parser.add_argument("--repeats", type=int, default=50_000, help="how many times to repeat the sample (default 50000)")
    parser.add_argument("--step", type=int, default=60, help="seconds added to every timestamp per repetition (default 60)")
    parser.add_argument("--crlf", action="store_true", help="use Windows line endings, as the original large file did")
    args = parser.parse_args()
    eol = "\r\n" if args.crlf else "\n"

    with open(args.sample, newline="") as f:
        rows = list(csv.reader(f))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", newline="") as out:
        for k in range(args.repeats):
            buffer = io.StringIO()
            for device, timestamp, value in rows:
                buffer.write(f"{device},{int(timestamp) + k * args.step},{value}{eol}")
            out.write(buffer.getvalue())
    print(f"wrote {args.repeats * len(rows):,} rows to {args.out}")


if __name__ == "__main__":
    main()
