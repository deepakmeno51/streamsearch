"""Record the hardware and software behind your benchmark numbers: python scripts/collect_env.py"""
import importlib.metadata as md
import os
import platform
import sqlite3
from pathlib import Path


def cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def ram_gb() -> str:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal"):
                return f"{int(line.split()[1]) / 1024 / 1024:.1f} GB"
    except OSError:
        pass
    return "unknown"


def version(package: str) -> str:
    try:
        return md.version(package)
    except md.PackageNotFoundError:
        return "not installed"


def count_lines(path: str) -> str:
    p = Path(path)
    return str(sum(1 for _ in p.open())) if p.exists() else "n/a"


rows = [
    ("OS", platform.platform()), ("CPU", cpu_model()), ("Logical cores", str(os.cpu_count())), ("RAM", ram_gb()),
    ("GPU", "none (CPU inference)"), ("Python", platform.python_version()), ("SQLite", sqlite3.sqlite_version),
    ("torch", version("torch")), ("sentence-transformers", version("sentence-transformers")),
    ("fastapi", version("fastapi")), ("uvicorn", version("uvicorn")), ("locust", version("locust")),
    ("Real corpus documents", count_lines("benchmarks/corpus.jsonl")),
    ("Golden queries (file entries)", "see benchmarks/golden_queries.json"),
]
table = "| item | value |\n|---|---|\n" + "\n".join(f"| {k} | {v} |" for k, v in rows)
print(table)
Path("benchmarks/results").mkdir(parents=True, exist_ok=True)
Path("benchmarks/results/environment.md").write_text(table + "\n")
