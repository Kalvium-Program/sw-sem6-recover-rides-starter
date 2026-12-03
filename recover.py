"""Recovery check: run the DAG once more and prove nothing was duplicated.

Run:  python recover.py
"""
import collections
import contextlib
import io
import json
import logging
import os
import pathlib
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
os.environ.setdefault("AIRFLOW_HOME", str(HERE / ".airflow"))
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(HERE / "dags"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
if not (pathlib.Path(os.environ["AIRFLOW_HOME"]) / "airflow.db").exists():
    print("First run: creating Airflow's local database (about 20 seconds)...")
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)

import pendulum  # noqa: E402

logging.disable(logging.CRITICAL)
sys.path.insert(0, str(HERE / "dags"))
from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DATA = HERE / "data"
dag = DagBag(dag_folder=str(HERE / "dags"), include_examples=False).get_dag("daily_rides")
before = json.loads((DATA / "trusted.json").read_text())

buf = io.StringIO()
with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
    run = dag.test(logical_date=pendulum.now("UTC"))
# The last error line in the task log: what actually went wrong.
errors = [ln.strip() for ln in buf.getvalue().splitlines()
          if ln.strip().startswith(("airflow.sdk.exceptions.", "KeyError", "ValueError", "FileNotFoundError"))]
states = {ti.task_id: ti.state for ti in run.get_task_instances()}

print("== Rerun ==")
for tid in ["load_raw", "build_candidate", "check_candidate", "publish_report"]:
    print(f"  {tid:<16} {states.get(tid)}")
print(f"  dag run          {run.state}")
if errors:
    print(f"  error in log     {errors[-1]}")

after = json.loads((DATA / "trusted.json").read_text())
counts = collections.Counter(r["ride_date"] for r in after)
dupes = sorted(k for k, n in counts.items() if n > 1)
print()
print("== Trusted report ==")
print(f"  before: {len(before)} rows   after: {len(after)} rows")
for r in after:
    print(f"  {r['ride_date']}  {r.get('rides')}")
print()
print("== Duplicate check ==")
print(f"  rows: {len(after)}   distinct ride_date: {len(counts)}   duplicates: {dupes or 'none'}")
