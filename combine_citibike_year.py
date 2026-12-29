#combines every CSV in one year's folder into a single file:
#  2026/*.csv -> 2026-citibike-tripdata-full.csv     (replaced if it already exists)
#
#the output has NO header row: citibike_analysis.py and citibike_od_analysis.py read these files by
#column position (column00, column01, ...), like the existing full CSVs.
#the new file is written under a temporary name and only takes the real name once it's complete,
#so a failed run never damages an existing one. that needs enough free space for the whole new file.
#
#run: python3 combine_citibike_year.py 2026

import re
import shutil
import sys
from pathlib import Path

here = Path(__file__).resolve().parent


def combine(year):
    folder = here / year
    if not folder.is_dir():
        raise SystemExit(f"no folder for {year} ({folder}): nothing done")
    files = sorted(folder.glob("*.csv"))
    if not files:
        raise SystemExit(f"no CSV files in {folder}: nothing done")

    #every file needs the same columns in the same order, since the header rows are dropped
    headers = {}
    for path in files:
        with open(path, "rb") as f:
            headers[path] = f.readline().strip()
    for path, header in headers.items():
        if not header.startswith(b"ride_id,") or header != headers[files[0]]:
            raise SystemExit(f"{path.name}: missing or different header row: nothing done")

    output = here / f"{year}-citibike-tripdata-full.csv"
    partial = here / f"{output.name}.partial"
    partial.unlink(missing_ok=True)          #left over from an interrupted run

    needed, free = sum(path.stat().st_size for path in files), shutil.disk_usage(here).free
    if needed > free:
        raise SystemExit(f"not enough disk space: needs {needed / 1e9:.1f} GB, {free / 1e9:.1f} GB free. "
                         f"free up at least {(needed - free) / 1e9:.1f} GB and rerun: nothing done")

    try:
        with open(partial, "wb") as out:
            for number, path in enumerate(files, 1):
                print(f"[{number}/{len(files)}] {path.name}", flush=True)
                with open(path, "rb") as f:
                    f.readline()             #skip the header
                    shutil.copyfileobj(f, out, 16 * 1024 * 1024)
                    f.seek(-1, 2)
                    if f.read(1) != b"\n":   #keep the next file's first row on its own line
                        out.write(b"\n")
        partial.replace(output)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise
    print(f"wrote {output} ({output.stat().st_size / 1e9:.1f} GB from {len(files)} files)")


if __name__ == "__main__":
    if len(sys.argv) != 2 or not re.fullmatch(r"\d{4}", sys.argv[1]):
        raise SystemExit("usage: python3 combine_citibike_year.py YEAR   (ex: 2026)")
    combine(sys.argv[1])
