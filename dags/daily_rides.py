"""Nightly rides pipeline: load, build, check, publish."""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable

from steps import build, check, load, publish

with DAG(
    dag_id="daily_rides",
    # Run every day at 06:00 New York time. Each run covers the 24 hours before it:
    # the run at 06:00 on 11 March has the data interval 10 March 06:00 -> 11 March 06:00.
    schedule=CronDataIntervalTimetable("0 6 * * *", timezone="America/New_York"),
    start_date=pendulum.datetime(2026, 3, 1, tz="America/New_York"),
    catchup=False,
    tags=["sprint2"],
    default_args={"retries": 0},
) as dag:
    load_raw = PythonOperator(task_id="load_raw", python_callable=load,
                              op_kwargs={"source_file": "tonight_rides.json"},
                              execution_timeout=timedelta(seconds=10))
    build_candidate = PythonOperator(task_id="build_candidate", python_callable=build)
    check_candidate = PythonOperator(task_id="check_candidate", python_callable=check,
                                     op_kwargs={"key": "ride_date"})
    publish_report = PythonOperator(task_id="publish_report", python_callable=publish)

    # Dependencies: what must finish before what.
    load_raw >> build_candidate >> check_candidate >> publish_report
