"""Run the local quick start inside the existing Airflow image."""

import argparse
import os
import time
from uuid import uuid4
from urllib.parse import quote

import psycopg
import requests

from weather_etl.cities import CITIES
from weather_etl.load import database_settings
from weather_etl.dates import today_in_manila

API = "http://airflow-api-server:8080"
DAG = f"{API}/api/v2/dags/weather_etl"
RUNS = f"{DAG}/dagRuns"


def login(session):
    response = session.post(
        f"{API}/auth/token",
        json={"username": "admin", "password": os.environ["AIRFLOW_ADMIN_PASSWORD"]},
        timeout=15,
    )
    response.raise_for_status()
    session.headers["Authorization"] = "Bearer " + response.json()["access_token"]


def wait_for_dag(session):
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        response = session.get(DAG, timeout=15)
        if response.status_code != 404:
            response.raise_for_status()
            dag = response.json()
            if dag["is_paused"]:
                raise RuntimeError("Unpause weather_etl in Airflow and retry.")
            if not dag.get("is_stale"):
                return
        time.sleep(5)
    raise TimeoutError("weather_etl did not register. Check airflow-dag-processor logs.")


def collect(session, day):
    # Resume a quick start interrupted while its run was still active.
    prefix = f"manual__quickstart_{day}_"
    response = session.get(RUNS, params={"state": ["queued", "running"]}, timeout=15)
    response.raise_for_status()
    active = response.json()["dag_runs"]
    run_id = next(
        (run["dag_run_id"] for run in active
         if run["state"] in ("running", "queued") and run["dag_run_id"].startswith(prefix)),
        None,
    )
    if run_id is None:
        run_id = prefix + uuid4().hex
        response = session.post(
            RUNS,
            json={"dag_run_id": run_id, "logical_date": None, "conf": {"weather_date": str(day)}},
            timeout=15,
        )
        response.raise_for_status()
    print(f"Waiting for weather_etl run {run_id}...", flush=True)
    # Allow the DAG's two five-minute retry delays.
    deadline = time.monotonic() + 1200
    url = f"{RUNS}/{quote(run_id, safe='')}"
    while time.monotonic() < deadline:
        response = session.get(url, timeout=15)
        if response.status_code == 401:
            login(session)
            continue
        response.raise_for_status()
        state = response.json()["state"]
        if state == "success":
            print(f"Airflow run {run_id} succeeded.")
            return
        if state == "failed":
            raise RuntimeError(f"Run {run_id} failed. Check the failed tasks in Airflow.")
        time.sleep(5)
    raise TimeoutError(f"Run {run_id} is still pending after 20 minutes. Check Airflow.")


def coverage(day):
    with psycopg.connect(**database_settings()) as connection:
        rows = connection.execute(
            """
            SELECT city, data_as_of_utc FROM daily_weather_summary
            WHERE weather_date = %s AND timezone = 'Asia/Manila'
              AND data_type = 'forecast' AND is_complete_day AND hours_available = 24
            """,
            (day,),
        )
        return dict(rows)


def verify_or_collect(session, day, refresh):
    cities = {city.name for city in CITIES.values()}
    before = coverage(day)
    if refresh or not cities.issubset(before):
        collect(session, day)
        after = coverage(day)
        missing = cities.difference(after)
        if missing:
            raise RuntimeError(f"Incomplete forecast for {day}: {', '.join(sorted(missing))}")
        if refresh:
            stale = [city for city in cities if city in before and after[city] <= before[city]]
            if stale:
                raise RuntimeError(f"No newer forecast for {', '.join(sorted(stale))}")
    else:
        print("Today's forecast is complete. Skipping collection.")
    for city in sorted(cities):
        print(f"{city}: 24 verified forecast hours for {day} (Asia/Manila)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    with requests.Session() as session:
        login(session)
        wait_for_dag(session)
        verify_or_collect(session, today_in_manila(), args.refresh)


if __name__ == "__main__":
    main()
