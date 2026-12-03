# Airflow practice: diagnose and recover a failed run, rides

Needs **Python 3.12** (the course pins 3.12; see `.python-version`) and Git. No Docker.
On Windows, use **WSL2 (Ubuntu)**: Airflow does not run on native Windows.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install "apache-airflow==3.2.2" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt"
```

## Replay an incident

```bash
python incident.py slow       # the source answered too slowly (load_raw allows 10 seconds)
python recover.py             # run the DAG once: task states, error line, trusted report, duplicate check

python incident.py renamed    # the source renamed a required column
python recover.py

python incident.py clean      # the source is fixed: good file, normal speed
python recover.py
```

`recover.py` never resets the trusted report, so you can see whether a rerun adds rows twice.
To start again from the original report: `cp data/trusted_start.json data/trusted.json`.

The runbook is in `RUNBOOK.md`. The DAG is `dags/daily_rides.py`.
