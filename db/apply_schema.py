"""Apply db/schema.sql to DATABASE_URL. Safe to run twice.

    python db/apply_schema.py          # create tables if missing
    python db/apply_schema.py --reset  # drop both tables, then recreate (deletes data)

Works for local Docker Postgres and for Neon (keep ?sslmode=require in the URL).
An exported DATABASE_URL wins over the one in .env.
"""

import os
import sys
from pathlib import Path

import psycopg
from psycopg.conninfo import conninfo_to_dict
from dotenv import load_dotenv

SCHEMA = Path(__file__).with_name("schema.sql")


def main() -> None:
    load_dotenv()
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL is not set (copy .env.example to .env)")

    # Say where we are about to write, without the password.
    info = conninfo_to_dict(url)
    print(f"target: {info.get('host', 'localhost')}:{info.get('port', 5432)}/{info.get('dbname', '')} "
          f"(user {info.get('user', '?')}, sslmode {info.get('sslmode', 'default')})")

    reset = "--reset" in sys.argv[1:]
    with psycopg.connect(url, connect_timeout=15, prepare_threshold=None) as conn:  # commits on clean exit
        if reset:
            conn.execute("DROP TABLE IF EXISTS flow_readings, rdii_alerts")
            print("dropped flow_readings, rdii_alerts")
        conn.execute(SCHEMA.read_text(encoding="utf-8"))
    print("schema applied")


if __name__ == "__main__":
    main()
