"""Run the full Medallion pipeline: Bronze -> Silver -> Gold, with checks.

Usage (from anywhere, with the project's .venv Python):
    python run_pipeline.py

Each step runs as its own process. If a step fails, the run stops so Gold is
never built from incomplete Silver data. Spark's output and a summary of every
step go to logs/pipeline_<timestamp>.log; the console shows the summary only.
Exit code is 0 on success and 1 on any failure, so schedulers can detect it.
"""
from __future__ import annotations

import logging
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import duckdb

PROJECT = Path(__file__).resolve().parent
LOG_DIR = PROJECT / "logs"

BRONZE_CSV = PROJECT / "data/bronze/2026.csv"  # must match bronze_to_silver.py
SILVER = PROJECT / "data/silver/transactions_clean/*.parquet"
DIM_MERCHANT = PROJECT / "data/gold/dim_merchant/*.parquet"
FACT = PROJECT / "data/gold/fact_transactions/*.parquet"

STEPS = [
    ("Bronze -> Silver", "scripts/bronze_to_silver.py"),
    ("Silver -> Gold", "scripts/silver_to_gold.py"),
]

log = logging.getLogger("pipeline")


class CheckFailed(Exception):
    pass


def setup_logging() -> Path:
    LOG_DIR.mkdir(exist_ok=True)
    log_file = LOG_DIR / f"pipeline_{datetime.now():%Y%m%d_%H%M%S}.log"
    fmt = logging.Formatter("%(asctime)s  %(levelname)-7s %(message)s", "%H:%M:%S")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file, encoding="utf-8")):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    log.setLevel(logging.INFO)
    return log_file


def spark_env() -> dict[str, str]:
    """Environment for the Spark steps, so they also work from Task Scheduler."""
    env = os.environ.copy()
    env.setdefault("HADOOP_HOME", r"C:\hadoop")
    hadoop_bin = str(Path(env["HADOOP_HOME"]) / "bin")
    if hadoop_bin.lower() not in env.get("PATH", "").lower():
        env["PATH"] = hadoop_bin + os.pathsep + env.get("PATH", "")
    # Make Spark's Python workers use this same interpreter (.venv).
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return env


def run_step(name: str, script: str, log_file: Path) -> None:
    log.info("START  %s (%s)", name, script)
    started = time.perf_counter()
    with open(log_file, "a", encoding="utf-8") as out:
        out.write(f"\n----- {name}: Spark output -----\n")
        out.flush()
        result = subprocess.run(
            [sys.executable, script],
            cwd=PROJECT,  # scripts use paths relative to the project folder
            env=spark_env(),
            stdout=out,
            stderr=subprocess.STDOUT,
        )
    elapsed = time.perf_counter() - started
    if result.returncode != 0:
        raise CheckFailed(f"{name} failed (exit code {result.returncode}) after {elapsed:.1f}s")
    log.info("DONE   %s in %.1fs", name, elapsed)


def scalar(sql: str):
    """Run a query that returns a single value (e.g. a COUNT)."""
    return duckdb.sql(sql).fetchall()[0][0]


def count(glob: Path) -> int:
    return scalar(f"SELECT COUNT(*) FROM '{glob.as_posix()}'")


def check_bronze() -> int:
    if not BRONZE_CSV.exists():
        raise CheckFailed(f"Bronze file not found: {BRONZE_CSV}")
    rows = scalar(
        f"SELECT COUNT(*) FROM read_csv('{BRONZE_CSV.as_posix()}', header=true, all_varchar=true)"
    )
    if rows == 0:
        raise CheckFailed("Bronze file has no data rows")
    log.info("CHECK  Bronze rows: %d", rows)
    return rows


def check_silver(bronze_rows: int) -> int:
    rows = count(SILVER)
    if rows == 0:
        raise CheckFailed("Silver is empty")
    if rows > bronze_rows:
        raise CheckFailed(f"Silver has more rows ({rows}) than Bronze ({bronze_rows})")
    null_dates = scalar(
        f"SELECT COUNT(*) FROM '{SILVER.as_posix()}' WHERE \"Transaction Date\" IS NULL"
    )
    if null_dates:
        raise CheckFailed(f"{null_dates} Silver rows have an unparseable Transaction Date")
    log.info("CHECK  Silver rows: %d (%d duplicate(s) removed)", rows, bronze_rows - rows)
    return rows


def check_gold(silver_rows: int) -> None:
    fact_rows = count(FACT)
    merchants = count(DIM_MERCHANT)
    if fact_rows != silver_rows:
        raise CheckFailed(f"fact_transactions has {fact_rows} rows but Silver has {silver_rows}")
    orphans = scalar(f"""
        SELECT COUNT(*) FROM '{FACT.as_posix()}' f
        LEFT JOIN '{DIM_MERCHANT.as_posix()}' m USING (merchant_key)
        WHERE m.merchant_key IS NULL
    """)
    if orphans:
        raise CheckFailed(f"{orphans} fact rows have no matching merchant in dim_merchant")
    log.info("CHECK  Gold: %d fact rows, %d merchants, all keys match", fact_rows, merchants)


def main() -> int:
    log_file = setup_logging()
    log.info("Pipeline run started. Log: %s", log_file.relative_to(PROJECT))
    started = time.perf_counter()
    try:
        bronze_rows = check_bronze()
        run_step(*STEPS[0], log_file)
        silver_rows = check_silver(bronze_rows)
        run_step(*STEPS[1], log_file)
        check_gold(silver_rows)
    except CheckFailed as err:
        log.error("FAILED %s", err)
        log.error("Pipeline stopped. See %s for details.", log_file.relative_to(PROJECT))
        return 1
    except Exception:
        log.exception("FAILED with an unexpected error")
        return 1
    log.info("SUCCESS Pipeline finished in %.1fs", time.perf_counter() - started)
    return 0


if __name__ == "__main__":
    sys.exit(main())
