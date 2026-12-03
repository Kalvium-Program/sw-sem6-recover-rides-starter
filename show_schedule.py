"""Show when the DAG runs and which data window each run covers. Reads the DAG's own timetable.

Run:  python show_schedule.py
"""
import logging
import pathlib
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

logging.disable(logging.CRITICAL)
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "dags"))
from airflow.dag_processing.dagbag import DagBag  # noqa: E402
from airflow.timetables.base import TimeRestriction  # noqa: E402

DAG_ID = "daily_rides"
TZ = "America/New_York"
dag = DagBag(dag_folder=str(HERE / "dags"), include_examples=False).get_dag(DAG_ID)

print(f"== Schedule of {DAG_ID}: the next 3 runs from 10 March 2026 (New York time) ==")
print(f"  {'run starts at':<18} {'data interval (start -> end)':<36}")
last = None
for _ in range(3):
    info = dag.timetable.next_dagrun_info(
        last_automated_data_interval=last,
        restriction=TimeRestriction(earliest=pendulum.datetime(2026, 3, 10, 10, tz="UTC"), latest=None, catchup=True),
    )
    di = info.data_interval
    fmt = "D MMM HH:mm"
    print(f"  {info.run_after.in_tz(TZ).format(fmt):<18} {di.start.in_tz(TZ).format(fmt)} -> {di.end.in_tz(TZ).format(fmt)}")
    last = di
