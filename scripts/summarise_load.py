"""Markdown table from locust CSVs:  python scripts/summarise_load.py benchmarks/results"""
import csv
import glob
import os
import sys

folder = sys.argv[1] if len(sys.argv) > 1 else "benchmarks/results"
print("| run | requests | fail | req/s | p50 ms | p95 ms | p99 ms |\n|---|---:|---:|---:|---:|---:|---:|")
for path in sorted(glob.glob(os.path.join(folder, "*_stats.csv"))):
    with open(path) as f:
        row = next((r for r in csv.DictReader(f) if r["Name"] == "Aggregated"), None)
    if row:
        label = os.path.basename(path).removesuffix("_stats.csv")
        print(f"| {label} | {row['Request Count']} | {row['Failure Count']} | {float(row['Requests/s']):.1f} | "
              f"{row['50%']} | {row['95%']} | {row['99%']} |")
