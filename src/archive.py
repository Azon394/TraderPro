"""Verified Binance Vision spot archives for the two-day pilot."""

import hashlib
import time
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data/raw"
BASE = "https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1m/"
DAYS = ("2024-12-31", "2025-01-01")


def download(url: str) -> bytes:
    with urlopen(url, timeout=30) as response:
        return response.read()


def fetch(day: str, refresh: bool = False) -> tuple[Path, str]:
    """Verify the cached file or replace it after checking the remote hash."""
    if day not in DAYS:
        raise ValueError(day)
    RAW.mkdir(parents=True, exist_ok=True)
    path = RAW / f"BTCUSDT-1m-{day}.zip"
    check = Path(str(path) + ".CHECKSUM")
    for attempt in range(3):
        try:
            if refresh or not (path.exists() and check.exists()):
                checksum = download(BASE + check.name)
                payload = download(BASE + path.name)
            else:
                checksum = check.read_bytes()
                payload = path.read_bytes()
            digest = hashlib.sha256(payload).hexdigest()
            if checksum.decode().split() != [digest, path.name]:
                raise ValueError(f"Invalid checksum for {path.name}")
            if refresh or not check.exists() or not path.exists():
                path.write_bytes(payload)
                check.write_bytes(checksum)
            return path, digest
        except (OSError, ValueError):
            if attempt == 2:
                raise
            refresh = True
            time.sleep(2 ** attempt)
    raise RuntimeError(day)


if __name__ == "__main__":
    for date in DAYS:
        print(fetch(date))
