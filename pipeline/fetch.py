"""Download the six monthly files and the zone table into data/landing/, checking each hash.

    python -m pipeline.fetch
"""

import hashlib
import subprocess

from .warehouse import LANDING

BASE = "https://d37ci6vzurychx.cloudfront.net"
FILES = {
    "trip-data/yellow_tripdata_2024-01.parquet": "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510",
    "trip-data/yellow_tripdata_2024-02.parquet": "c76c43c18c6c6664080dd920baab4928988d5786a6b65980792ca7cd796f9f20",
    "trip-data/yellow_tripdata_2024-11.parquet": "5ef321876de5007a7c147a347389133fc94fd7ac28f82eb1d57d8f2cf05cfd3b",
    "trip-data/yellow_tripdata_2024-12.parquet": "41ebf7db80bebde60c58e5143c14cdf38ad04a0f3e3ff44215b3e240d55f6c78",
    "trip-data/yellow_tripdata_2025-01.parquet": "9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a",
    "trip-data/yellow_tripdata_2025-02.parquet": "037cba555a73663f3a51a2c27816e40e3feb364769942bdf122b9da31e377bd3",
    "misc/taxi_zone_lookup.csv": "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
}


def main():
    LANDING.mkdir(parents=True, exist_ok=True)
    for path, digest in FILES.items():
        out = LANDING / path.split("/")[-1]
        if not out.exists():
            subprocess.run(["curl", "-sSfL", "--max-time", "900", "-o", str(out), f"{BASE}/{path}"], check=True)
        got = hashlib.sha256(out.read_bytes()).hexdigest()
        status = "ok" if got == digest else "DIFFERENT from the file this analysis used"
        print(f"{out.name}: {status}")


if __name__ == "__main__":
    main()
