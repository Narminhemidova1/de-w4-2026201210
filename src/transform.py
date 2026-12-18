import json
import sys
from pathlib import Path

import pandas as pd

from extract import BRONZE_DIR, log, setup_logging

SILVER_DIR = Path("silver")
GOLD_DIR = Path("gold")
PM25_LIMIT = 35


def to_silver(day):
    files = sorted((BRONZE_DIR / day).glob("page_*.json"),
                   key=lambda p: int(p.stem.split("_")[1]))
    if not files:
        raise FileNotFoundError(f"Bronze tapılmadı: {BRONZE_DIR / day}")

    frames = []
    for f in files:
        items = json.loads(f.read_text(encoding="utf-8"))["items"]
        if items:
            frames.append(pd.DataFrame(items))
    df = pd.concat(frames, ignore_index=True)

    df = df.astype({"sensor": "string", "city": "string",
                    "temp_c": "float64", "pm25": "float64"})
    df["ts"] = pd.to_datetime(df["ts"])

    raw_rows = len(df)
    df = df.drop_duplicates(subset=["sensor", "ts"]).sort_values(["sensor", "ts"])
    df = df.reset_index(drop=True)

    path = SILVER_DIR / day / "readings.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    log.info("SILVER_DONE date=%s raw_rows=%s silver_rows=%s", day, raw_rows, len(df))
    return df


def to_gold(df, day):
    df = df.copy()
    df["day"] = df["ts"].dt.date.astype(str)
    gold = df.groupby(["sensor", "day"], as_index=False).agg(
        avg_temp_c=("temp_c", "mean"),
        max_pm25=("pm25", "max"),
        hours_pm25_gt35=("pm25", lambda s: int((s > PM25_LIMIT).sum())),
    )
    gold["avg_temp_c"] = gold["avg_temp_c"].round(2)

    path = GOLD_DIR / day / "gold.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    gold.to_parquet(path, index=False)
    log.info("GOLD_DONE date=%s gold_rows=%s", day, len(gold))
    return gold


def transform_day(day):
    return to_gold(to_silver(day), day)


if __name__ == "__main__":
    setup_logging()
    print(transform_day(sys.argv[1]).to_string(index=False))