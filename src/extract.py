import json
import logging
import random
import sys
import time
from pathlib import Path

import requests

BASE_URL = "http://127.0.0.1:8000/v1/readings"
PER_PAGE = 20
TIMEOUT = (3, 10)          # (qoşulma, oxuma) saniyə
MAX_RETRIES = 6            # ilk cəhddən sonra ən çox 6 təkrar
BACKOFF_BASE = 1.0         # saniyə
BACKOFF_CAP = 30.0
BRONZE_DIR = Path("bronze")
LOG_FILE = Path("logs/pipeline.log")

log = logging.getLogger("pipeline")


class ExtractError(Exception):
    pass


def setup_logging():
    LOG_FILE.parent.mkdir(exist_ok=True)
    if log.handlers:
        return
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    for handler in (logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler()):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def fetch_page(session, day, page, stats):
    params = {"date": day, "page": page, "per_page": PER_PAGE}
    for attempt in range(MAX_RETRIES + 1):
        wait = 0.0
        try:
            stats["requests"] += 1
            resp = session.get(BASE_URL, params=params, timeout=TIMEOUT)
            status = resp.status_code
        except (requests.Timeout, requests.ConnectionError) as exc:
            status = type(exc).__name__
            resp = None

        if status == 200:
            log.info("GET date=%s page=%s attempt=%s status=200", day, page, attempt)
            return resp.json()

        if status == 429:
            stats["429"] += 1
            retry_after = float(resp.headers.get("Retry-After", 1))
            wait = retry_after + random.uniform(0, 1)       # Retry-After + jitter
        elif status == 503 or resp is None:
            stats["503" if status == 503 else "network"] += 1
            wait = min(BACKOFF_CAP, BACKOFF_BASE * 2 ** attempt) * random.uniform(0.5, 1.0)
        else:
            raise ExtractError(f"Təkrar cəhd mənasızdır: status={status} date={day} page={page}")

        if attempt == MAX_RETRIES:
            break
        stats["retries"] += 1
        stats["max_wait"] = max(stats["max_wait"], wait)
        log.warning("GET date=%s page=%s attempt=%s status=%s wait=%.2f",
                    day, page, attempt, status, wait)
        time.sleep(wait)

    raise ExtractError(f"{MAX_RETRIES + 1} cəhddən sonra uğursuz: date={day} page={page}")


def iter_pages(session, day, stats):
    page = 1
    while True:
        data = fetch_page(session, day, page, stats)
        if not data["items"]:
            return
        yield page, data
        page += 1


def extract_day(day):
    stats = {"requests": 0, "429": 0, "503": 0, "network": 0, "retries": 0, "max_wait": 0.0}
    folder = BRONZE_DIR / day
    folder.mkdir(parents=True, exist_ok=True)
    rows = 0
    with requests.Session() as session:
        for page, data in iter_pages(session, day, stats):
            path = folder / f"page_{page}.json"
            path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
            rows += len(data["items"])
    log.info("EXTRACT_DONE date=%s rows=%s requests=%s r429=%s r503=%s retries=%s max_wait=%.2f",
             day, rows, stats["requests"], stats["429"], stats["503"],
             stats["retries"], stats["max_wait"])
    return rows


if __name__ == "__main__":
    setup_logging()
    extract_day(sys.argv[1])