# Personal Finance Medallion Pipeline

A local data engineering pipeline that turns a raw bank-statement CSV into a
clean, queryable **star schema**, using the **Medallion architecture**
(Bronze → Silver → Gold) with **PySpark**, **Parquet** and **DuckDB**.

It runs entirely on a Windows laptop with free tools, but follows the same
patterns used in cloud data platforms (e.g. S3 + Glue/Spark + Redshift/Athena).

## Architecture

```
 ┌──────────────┐     bronze_to_silver.py      ┌──────────────────┐     silver_to_gold.py      ┌──────────────────────┐
 │   BRONZE     │  ─────────────────────────▶  │     SILVER       │  ───────────────────────▶  │        GOLD          │
 │ raw bank CSV │   dedupe · parse dates ·     │ cleaned Parquet  │   build star schema        │ dim_merchant         │
 │ (as exported)│   clean merchant names ·     │ transactions     │                            │ fact_transactions    │
 └──────────────┘   assign categories          └──────────────────┘                            └──────────┬───────────┘
                                                                                                          │
                                                                                         query_warehouse.py (DuckDB SQL)
```

| Layer  | Location                          | Format  | Contents |
|--------|-----------------------------------|---------|----------|
| Bronze | `data/bronze/`                    | CSV     | Raw export from the bank, untouched |
| Silver | `data/silver/transactions_clean/` | Parquet | Deduplicated rows, typed dates, standardised merchant names, spending categories |
| Gold   | `data/gold/`                      | Parquet | Star schema ready for analytics |

### Gold star schema

```
            ┌──────────────────────┐
            │    dim_merchant      │
            │──────────────────────│
            │ merchant_key (PK)    │
            │ merchant_clean       │
            │ category             │
            └──────────┬───────────┘
                       │ 1
                       │
                       │ *
            ┌──────────┴───────────┐
            │  fact_transactions   │
            │──────────────────────│
            │ date_key (yyyyMMdd)  │
            │ Transaction Date     │
            │ merchant_key (FK)    │
            │ Debit Amount         │
            │ Credit Amount        │
            │ Transaction Type     │
            └──────────────────────┘
```

## Tech stack

| Tool | Role |
|------|------|
| PySpark 3.5 | Distributed transformation engine (Bronze → Silver → Gold) |
| Parquet | Columnar, compressed, typed storage for Silver and Gold |
| DuckDB | In-process SQL engine used as a local "warehouse" over the Gold Parquet files |
| Python venv | Isolated, reproducible environment (`requirements.txt`) |

## Project structure

```
personal-finance-medallion-pipeline/
├── scripts/
│   ├── bronze_to_silver.py     # clean, dedupe, categorise → Silver Parquet
│   ├── silver_to_gold.py       # build dim_merchant + fact_transactions
│   └── query_warehouse.py      # DuckDB SQL over the Gold layer
├── data/                       # git-ignored: never committed
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── logs/                       # git-ignored: one log file per pipeline run
├── run_pipeline.py             # runs every step in order with data-quality checks
├── requirements.txt
└── README.md
```

## Data privacy

The whole `data/` folder is listed in `.gitignore`, so real bank statements and
everything derived from them stay on the local machine. Only code is published.
Notebooks are committed with outputs cleared.

## Getting started (Windows)

### 1. Prerequisites

- Python 3.12
- Java 17 (e.g. Microsoft Build of OpenJDK 17), with `JAVA_HOME` set
- Git

### 2. Hadoop helpers for Windows

Spark uses Hadoop's file system code, which on Windows needs two native helper
files. Without them, writing Parquet fails with
`HADOOP_HOME and hadoop.home.dir are unset` or
`UnsatisfiedLinkError: NativeIO$Windows.access0`.

1. Download `winutils.exe` and `hadoop.dll` for Hadoop **3.3.x**
   (PySpark 3.5 bundles Hadoop 3.3.4), e.g. from the community-maintained
   `cdarlint/winutils` repository, folder `hadoop-3.3.6/bin`.
2. Put both files in `C:\hadoop\bin`.
3. Set the environment variables, then open a new terminal:

```powershell
[Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
[Environment]::SetEnvironmentVariable("Path", [Environment]::GetEnvironmentVariable("Path","User") + ";C:\hadoop\bin", "User")
```

### 3. Set up the environment

```powershell
git clone https://github.com/1DataDonna/personal-finance-medallion-pipeline.git
cd personal-finance-medallion-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4. Add input data

Save a bank-statement export as `data/bronze/2026.csv` with these columns:

```
Transaction Date,Transaction Type,Transaction Description,Debit Amount,Credit Amount,Balance
30/11/2026,DEB,TESCO STORES 2699,23.15,,946.90
28/10/2026,BGC,EMPLOYER PAYROLL,,2298.81,970.05
```

Dates are `dd/MM/yyyy`. Remove any account numbers before using real data.

### 5. Run the pipeline

One command runs every step in order, with data-quality checks between layers:

```powershell
python run_pipeline.py
```

```
17:32:33  INFO    CHECK  Bronze rows: 501
17:32:33  INFO    START  Bronze -> Silver (scripts/bronze_to_silver.py)
17:32:40  INFO    DONE   Bronze -> Silver in 7.9s
17:32:40  INFO    CHECK  Silver rows: 501 (0 duplicate(s) removed)
17:32:40  INFO    START  Silver -> Gold (scripts/silver_to_gold.py)
17:32:48  INFO    DONE   Silver -> Gold in 7.4s
17:32:48  INFO    CHECK  Gold: 501 fact rows, 143 merchants, all keys match
17:32:48  INFO    SUCCESS Pipeline finished in 15.4s
```

The runner:

- stops at the first failed step, so Gold is never built from incomplete Silver data
- checks that Bronze exists and has rows, Silver has no more rows than Bronze and
  no unparseable dates, and every fact row matches a merchant in `dim_merchant`
- writes Spark's full output to `logs/pipeline_<timestamp>.log` (git-ignored)
- returns exit code 0 on success and 1 on failure, so a scheduler can detect problems
- works from any folder, so it can be scheduled with Windows Task Scheduler

The steps can still be run individually:

```powershell
python scripts/bronze_to_silver.py
python scripts/silver_to_gold.py
```

### 6. Query the Gold layer

```powershell
python scripts/query_warehouse.py                     # spend by category
python scripts/query_warehouse.py silver              # preview Silver
python scripts/query_warehouse.py dim_merchant        # preview a Gold table
python scripts/query_warehouse.py fact_transactions
```

## What I learned

- Designing a Medallion (Bronze/Silver/Gold) data lake and why each layer exists
- Cleaning and standardising messy real-world text data with PySpark
- Modelling a star schema with surrogate keys
- Why columnar Parquet beats CSV for analytics (smaller, typed, column pruning)
- Running Spark on Windows (Java, `HADOOP_HOME`, `winutils.exe`, `hadoop.dll`)
- Keeping sensitive data out of version control

## Next steps

- Add a separate **Income** category for credits (`BGC`) and more spending rules
- Add a `dim_date` table to complete the star schema
- Replace `monotonically_increasing_id()` with stable surrogate keys
- Schedule `run_pipeline.py` with Windows Task Scheduler
- Orchestrate the steps with Prefect or Airflow
