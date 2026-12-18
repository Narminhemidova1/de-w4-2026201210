import sqlite3
import sys
from pathlib import Path

import pandas as pd

from extract import log, setup_logging
from transform import GOLD_DIR

DB_PATH = Path("gold.db")

DDL = """
CREATE TABLE IF NOT EXISTS gold_daily (
    sensor          TEXT NOT NULL,
    day             TEXT NOT NULL,
    avg_temp_c      REAL,
    max_pm25        REAL,
    hours_pm25_gt35 INTEGER,
    PRIMARY KEY (sensor, day)
)
"""

UPSERT = """
INSERT INTO gold_daily (sensor, day, avg_temp_c, max_pm25, hours_pm25_gt35)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (sensor, day) DO UPDATE SET
    avg_temp_c      = excluded.avg_temp_c,
    max_pm25        = excluded.max_pm25,
    hours_pm25_gt35 = excluded.hours_pm25_gt35
"""


def load_day(day):
    gold = pd.read_parquet(GOLD_DIR / day / "gold.parquet")
    rows = gold.astype(object).values.tolist()
    con = sqlite3.connect(DB_PATH)
    try:
        con.execute(DDL)
        before = con.execute("SELECT COUNT(*) FROM gold_daily").fetchone()[0]
        with con:
            con.executemany(UPSERT, rows)
        after = con.execute("SELECT COUNT(*) FROM gold_daily").fetchone()[0]
    finally:
        con.close()
    log.info("LOAD_DONE date=%s upserted=%s count_before=%s count_after=%s",
             day, len(rows), before, after)


if __name__ == "__main__":
    setup_logging()
    load_day(sys.argv[1])