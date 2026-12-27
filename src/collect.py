"""Import and verify the fixed two-day Binance spot pilot."""

import csv
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.parquet as pq

from archive import BASE, DAYS, ROOT, fetch

MINUTE = 60_000_000
DAY = 1440 * MINUTE
DB = ROOT / "data/database/pilot.sqlite"
OUT = ROOT / "data/exports/binance_spot_btcusdt_1m_pilot_v001"
KEY = ("binance", "spot", "BTCUSDT", 60)
PRICES = ("open", "high", "low", "close", "volume")


def midnight(day: str) -> int:
    return int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()) * 10**6


def parse(row: list[str], start: int) -> tuple:
    """Keep original inclusive close instant, converted to microseconds."""
    if len(row) != 12:
        raise ValueError("column count")
    scale = 1000 if start < midnight("2025-01-01") else 1
    ts, end = int(row[0]) * scale, int(row[6]) * scale
    if not start <= ts < start + DAY or ts % MINUTE or end != ts + MINUTE - scale:
        raise ValueError("time")
    values = list(map(Decimal, row[1:6]))
    if not all(x.is_finite() for x in values):
        raise ValueError("nonfinite")
    o, h, low, c, v = values
    if not (0 < low <= min(o, c) <= max(o, c) <= h and v >= 0):
        raise ValueError("OHLCV")
    return ts, end, *row[1:6]


def read_day(day: str, refresh: bool) -> tuple:
    path, digest = fetch(day, refresh)
    start = midnight(day)
    rows = {}
    issues = []
    with ZipFile(path) as archive, archive.open(path.stem + ".csv") as stream:
        for n, raw in enumerate(csv.reader(TextIOWrapper(stream)), 1):
            try:
                row = parse(raw, start)
            except (ValueError, InvalidOperation) as error:
                issues.append(("invalid", f"{path.name}:{n} {error}"))
                continue
            ts = row[0]
            if ts in rows:
                kind = "duplicate" if rows[ts] == row else "conflict"
                issues.append((kind, str(ts)))
            else:
                rows[ts] = row
    gaps = sorted(set(range(start, start + DAY, MINUTE)) - rows.keys())
    if gaps and not refresh:
        return read_day(day, True)
    issues.extend(("gap", str(ts)) for ts in gaps)
    return BASE + path.name, digest, rows, issues


def ingest(db: sqlite3.Connection, run: int, day: str) -> int:
    url, digest, rows, issues = read_day(day, False)
    with db:
        db.execute("INSERT OR IGNORE INTO source_files(url,sha256) VALUES(?,?)",
                   (url, digest))
        fid = db.execute("SELECT id FROM source_files WHERE url=? AND sha256=?",
                         (url, digest)).fetchone()[0]
        added = 0
        for ts, row in rows.items():
            record = (*KEY, *row, fid)
            result = db.execute(
                "INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT DO NOTHING", record)
            if result.rowcount:
                added += 1
            else:
                old = db.execute(
                    "SELECT * FROM candles WHERE source=? AND market=? "
                    "AND symbol=? AND interval_seconds=? AND open_time_utc=?",
                    (*KEY, ts)).fetchone()
                if old[:-1] != record[:-1]:
                    issues.append(("conflict", str(ts)))
        db.executemany("INSERT INTO data_issues VALUES(?,?,?)",
                       [(run, *issue) for issue in issues])
    return added


def export(db: sqlite3.Connection, run: int, added: int) -> dict:
    result = db.execute(
        "SELECT c.*, f.sha256 FROM candles c JOIN source_files f "
        "ON c.source_file_id=f.id WHERE source=? AND market=? AND symbol=? "
        "AND interval_seconds=? AND open_time_utc>=? AND open_time_utc<? "
        "ORDER BY open_time_utc",
        (*KEY, midnight(DAYS[0]), midnight(DAYS[-1]) + DAY))
    columns = [item[0] for item in result.description]
    rows = [dict(zip(columns, row)) for row in result]
    counts = dict(db.execute(
        "SELECT kind,count(*) FROM data_issues WHERE run_id=? GROUP BY kind",
        (run,)))
    expected = list(range(midnight(DAYS[0]), midnight(DAYS[-1]) + DAY, MINUTE))
    report = dict(rows=len(rows), expected=len(expected), issues=counts,
                  zero_volume=sum(Decimal(r["volume"]) == 0 for r in rows))
    if counts or [r["open_time_utc"] for r in rows] != expected:
        raise ValueError(report)
    arrays = {}
    for name in columns:
        values = [r[name] for r in rows]
        if name in PRICES:
            arrays[name] = pa.array(list(map(Decimal, values)), pa.decimal128(38, 8))
        elif name.endswith("_utc"):
            arrays[name] = pa.array(values, pa.timestamp("us", tz="UTC"))
        else:
            arrays[name] = pa.array(values)
    table = pa.table(arrays)
    OUT.mkdir(parents=True, exist_ok=True)
    target = OUT / "candles.parquet"
    temp = OUT / "pending.parquet"
    pq.write_table(table, temp, compression="zstd")
    if not pq.read_table(temp).equals(table, check_metadata=True):
        raise ValueError("Parquet mismatch")
    digest = hashlib.sha256(temp.read_bytes()).hexdigest()
    if target.exists() and target.read_bytes() != temp.read_bytes():
        raise ValueError("Changed dataset requires a new version")
    temp.replace(target)
    metadata = dict(
        version="pilot_v001", source=BASE, market="spot", symbol="BTCUSDT",
        interval_seconds=60, volume_unit="BTC", quote="USDT", days_utc=DAYS,
        timestamps="UTC us, inclusive close from source (ms in 2024, us in 2025)",
        terms="https://data.binance.vision/faq.pdf", pyarrow=pa.__version__,
        rows=len(rows), parquet_sha256=digest,
        files=list(db.execute("SELECT id,url,sha256 FROM source_files ORDER BY id")),
        generated_utc=datetime.now(UTC).isoformat())
    times = table["open_time_utc"].cast(pa.int64()).to_pylist()
    if times != expected:
        raise ValueError("Unexpected UTC timestamps")
    report.update(
        parquet_verified=True,
        first_open=datetime.fromtimestamp(times[0] // 10**6, UTC).isoformat(),
        last_open=datetime.fromtimestamp(times[-1] // 10**6, UTC).isoformat(),
        max_intraminute_range_pct=float(max(
            (Decimal(r["high"]) / Decimal(r["low"]) - 1) * 100 for r in rows)))
    for name, data in (("metadata", metadata), ("quality_report", report)):
        (OUT / f"{name}.json").write_text(json.dumps(data, indent=2), "utf8")
    return dict(report, run=run, added=added, unchanged=len(rows) - added)


def main() -> None:
    DB.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(DB)) as db:
        db.executescript(Path(__file__).with_name("schema.sql").read_text())
        with db:
            run = db.execute(
                "INSERT INTO import_runs(status) VALUES('running')").lastrowid
        try:
            added = sum(ingest(db, run, day) for day in DAYS)
            summary = json.dumps(export(db, run, added))
        except Exception as error:
            with db:
                db.execute("UPDATE import_runs SET status='failed',details=? "
                           "WHERE id=?", (str(error), run))
            raise
        with db:
            db.execute("UPDATE import_runs SET status='ok',details=? WHERE id=?",
                       (summary, run))
        print(summary)


if __name__ == "__main__":
    main()
