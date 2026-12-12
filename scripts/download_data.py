"""NYC TLC Yellow Taxi (Ocak 2024) ve Taxi Zone Lookup verilerini indirir ve doğrular."""

from __future__ import annotations

import hashlib
import sys
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"

FILES = [
    {
        "name": "yellow_tripdata_2024-01.parquet",
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
        "description": "NYC TLC Yellow Taxi Trip Records (Ocak 2024, ~2.96M yolculuk)",
    },
    {
        "name": "taxi_zone_lookup.csv",
        "url": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
        "description": "NYC TLC Taxi Zone Lookup (265 taksi bölgesi)",
    },
]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download_file(url: str, dest: Path) -> None:
    req = urllib.request.Request(url, headers={"User-Agent": "YMH421-NYC-Taxi/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, dest.open("wb") as out:
        total = int(resp.headers.get("Content-Length", 0))
        downloaded = 0
        while True:
            chunk = resp.read(1024 * 256)
            if not chunk:
                break
            out.write(chunk)
            downloaded += len(chunk)
            if total > 0:
                pct = downloaded * 100 / total
                sys.stdout.write(
                    f"\r  İndiriliyor: {downloaded / (1024*1024):.1f} / {total / (1024*1024):.1f} MB ({pct:.1f}%)"
                )
                sys.stdout.flush()
    print()


def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    for item in FILES:
        dest = RAW_DIR / item["name"]
        print(f"[+] {item['name']} — {item['description']}")
        if dest.exists() and dest.stat().st_size > 0:
            print(f"  Zaten mevcut ({dest.stat().st_size / (1024*1024):.2f} MB), atlanıyor.")
        else:
            download_file(item["url"], dest)
        digest = sha256_file(dest)
        size_mb = dest.stat().st_size / (1024 * 1024)
        print(f"  Boyut  : {size_mb:.2f} MB")
        print(f"  SHA256 : {digest}\n")

    print("Tüm veri dosyaları hazır:", RAW_DIR)


if __name__ == "__main__":
    main()
