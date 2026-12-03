"""Set up last night's incident, then run the DAG once, the way the scheduler did.

Run:  python incident.py slow       (the source answered too slowly)
      python incident.py renamed    (the source renamed a column)
      python incident.py clean      (put the good file back, no delay)
"""
import json
import pathlib
import shutil
import sys

DATA = pathlib.Path(__file__).resolve().parent / "data"
GOOD = DATA / "good_tonight_rides.json"
TONIGHT = DATA / "tonight_rides.json"
DELAY = DATA / "source_delay_seconds"

if not GOOD.exists():
    shutil.copy(TONIGHT, GOOD)
shutil.copy(GOOD, TONIGHT)
DELAY.unlink(missing_ok=True)

case = sys.argv[1] if len(sys.argv) > 1 else "clean"
if case == "slow":
    DELAY.write_text("15")          # the source takes 15 seconds; load_raw allows 10
elif case == "renamed":
    rows = json.loads(TONIGHT.read_text())
    for r in rows:
        r["rides_value"] = r.pop("rides")   # the source renamed rides -> rides_value
    TONIGHT.write_text(json.dumps(rows, indent=2))
print(f"incident set: {case}")
