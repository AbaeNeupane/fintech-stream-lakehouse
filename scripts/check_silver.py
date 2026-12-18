"""Day 4/5 check: are there duplicate event_ids in the Silver layer?

Reads RUSTFS_API_PORT, RUSTFS_ACCESS_KEY, RUSTFS_SECRET_KEY and SILVER_BUCKET from .env,
so there are no credentials in this file.   Usage:  python scripts/check_silver.py
"""

from pathlib import Path

import duckdb


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split(" #", 1)[0].strip()  # drop inline comments
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


env = load_env(Path(__file__).resolve().parents[1] / ".env")

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""
    SET s3_endpoint='localhost:{env.get("RUSTFS_API_PORT", "9000")}';
    SET s3_access_key_id='{env["RUSTFS_ACCESS_KEY"]}';
    SET s3_secret_access_key='{env["RUSTFS_SECRET_KEY"]}';
    SET s3_region='us-east-1';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
""")
bucket = env.get("SILVER_BUCKET", "silver")
rows, unique = con.execute(f"""
    select count(*), count(distinct event_id)
    from read_parquet('s3://{bucket}/payments/event_date=*/*.parquet', hive_partitioning=true)
""").fetchone()
print(f"rows={rows} unique_event_ids={unique} duplicates={rows - unique}")
