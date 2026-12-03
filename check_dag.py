"""Local dependency check. No scheduler or web UI needed.

1. Loads the DAG file the way Airflow does and prints what each task waits for.
2. Checks the rule: publish_report must wait for check_candidate.
3. Resets the trusted report, runs the DAG once end to end, and prints each task's final state
   and the dates in the trusted report.

Run:  python check_dag.py
"""
import contextlib
import io
import json
import logging
import pathlib
import shutil
import sys

import os
import subprocess

HERE_ = os.path.dirname(os.path.abspath(__file__))
# Keep Airflow's files inside this folder, and only load our DAG.
os.environ.setdefault("AIRFLOW_HOME", os.path.join(HERE_, ".airflow"))
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", os.path.join(HERE_, "dags"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
if not os.path.exists(os.path.join(os.environ["AIRFLOW_HOME"], "airflow.db")):
    print("First run: creating Airflow's local database (about 20 seconds)...")
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"],
                   check=True, capture_output=True)

import pendulum

HERE = pathlib.Path(__file__).resolve().parent
DATA = HERE / "data"
DAG_ID = "daily_rides"
KEY = "ride_date"
ORDER = ["load_raw", "build_candidate", "check_candidate", "publish_report"]

logging.disable(logging.CRITICAL)
sys.path.insert(0, str(HERE / "dags"))
from airflow.dag_processing.dagbag import DagBag  # noqa: E402

bag = DagBag(dag_folder=str(HERE / "dags"), include_examples=False)
if bag.import_errors:
    for path, err in bag.import_errors.items():
        print(f"IMPORT ERROR in {pathlib.Path(path).name}:\n{err}")
    sys.exit(1)
dag = bag.get_dag(DAG_ID)

print(f"== 1. What each task waits for ({DAG_ID}) ==")
for tid in ORDER:
    up = sorted(dag.get_task(tid).upstream_task_ids)
    print(f"  {tid:<16} waits for: {', '.join(up) if up else '(nothing: runs first)'}")

ok = "check_candidate" in dag.get_task("publish_report").get_flat_relative_ids(upstream=True)
print()
print("== 2. Rule: publish_report waits for check_candidate ==")
print("  PASS" if ok else "  FAIL: publish_report can run even when the check fails")

shutil.copy(DATA / "trusted_start.json", DATA / "trusted.json")
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    run = dag.test(logical_date=pendulum.datetime(2026, 3, 12, tz="UTC"))
states = {ti.task_id: ti.state for ti in run.get_task_instances()}

print()
print("== 3. One run with tonight's file ==")
for tid in ORDER:
    print(f"  {tid:<16} {states.get(tid)}")
print(f"  dag run          {run.state}")
dates = [r[KEY] for r in json.loads((DATA / "trusted.json").read_text())]
print(f"  trusted report   {len(dates)} rows: {', '.join(dates)}")
