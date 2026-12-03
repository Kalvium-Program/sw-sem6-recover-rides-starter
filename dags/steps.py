"""The four pipeline steps you already ran by hand in LU 3.13-3.15.
Each one reads and writes small files in data/, so the DAG runs the same on every laptop.
A step that fails raises an error, exactly like a script that exits with code 1."""
import json
import pathlib

DATA = pathlib.Path(__file__).resolve().parent.parent / "data"


def _read(name):
    return json.loads((DATA / name).read_text())


def _write(name, value):
    (DATA / name).write_text(json.dumps(value, indent=2))


def load(source_file, **_):
    """LU 3.13: land tonight's file in raw. A slow source is simulated by data/source_delay_seconds."""
    import time
    delay = DATA / "source_delay_seconds"
    if delay.exists():
        time.sleep(int(delay.read_text()))
    rows = _read(source_file)
    missing = [c for c in ("ride_date", "rides") if rows and c not in rows[0]]
    if missing:
        raise KeyError(f"load FAILED: required column(s) missing: {missing}")
    _write("raw.json", rows)
    print(f"load: {len(rows)} rows from {source_file}")


def build(**_):
    """LU 3.10: build the candidate report from raw."""
    rows = _read("raw.json")
    _write("candidate.json", rows)
    print(f"build: candidate has {len(rows)} rows")


def check(key, **_):
    """LU 3.15: blocking test. Each date must appear once."""
    rows = _read("candidate.json")
    keys = [r[key] for r in rows]
    dupes = sorted({k for k in keys if keys.count(k) > 1})
    if dupes:
        raise ValueError(f"check FAILED: {key} appears more than once: {dupes}")
    print(f"check: PASS, {len(rows)} unique {key} values")


def publish(**_):
    """LU 3.15: copy the candidate to the trusted report."""
    rows = _read("candidate.json")
    _write("trusted.json", rows)
    print(f"publish: trusted report now has {len(rows)} rows")
