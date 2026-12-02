"""Query the Silver/Gold Parquet layers with DuckDB.

Usage (from the project folder, with .venv active):
    python scripts/query_warehouse.py                 # spend by category (Gold star schema)
    python scripts/query_warehouse.py silver          # preview Silver rows
    python scripts/query_warehouse.py dim_merchant    # preview a Gold table
    python scripts/query_warehouse.py fact_transactions
"""
import sys

import duckdb

# Windows consoles default to cp1252, which can't print DuckDB's table borders.
sys.stdout.reconfigure(encoding="utf-8")

TABLES = {
    "silver": "data/silver/transactions_clean/*.parquet",
    "dim_merchant": "data/gold/dim_merchant/*.parquet",
    "fact_transactions": "data/gold/fact_transactions/*.parquet",
}

SPEND_BY_CATEGORY = f"""
SELECT m.category,
       COUNT(*)                                       AS txns,
       ROUND(SUM(COALESCE(f."Debit Amount", 0)), 2)  AS spent_gbp,
       ROUND(SUM(COALESCE(f."Credit Amount", 0)), 2) AS received_gbp
FROM '{TABLES["fact_transactions"]}' f
JOIN '{TABLES["dim_merchant"]}' m USING (merchant_key)
GROUP BY m.category
ORDER BY spent_gbp DESC
"""


def main() -> None:
    if len(sys.argv) == 1:
        duckdb.sql(SPEND_BY_CATEGORY).show()
        return

    name = sys.argv[1]
    if name not in TABLES:
        sys.exit(f"Unknown table '{name}'. Choose from: {', '.join(TABLES)}")
    duckdb.sql(f"SELECT * FROM '{TABLES[name]}' LIMIT 20").show()


if __name__ == "__main__":
    main()
