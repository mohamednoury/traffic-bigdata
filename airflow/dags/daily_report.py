
import json
import subprocess
import sys
import os

from pathlib import Path
from datetime import timedelta, date

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator


REPORTS = Path("/opt/airflow/reports")
REPO = os.getenv("TRAFFIC_REPO", "/opt/traffic")


def collect_daily_data(ti, dag_run, data_interval_start):

    conf = dag_run.conf or {}

    report_date = conf.get(
        "report_date",
        data_interval_start.in_timezone("UTC").to_date_string()
    )

    date.fromisoformat(report_date)

    REPORTS.mkdir(parents=True, exist_ok=True)

    output = REPORTS / f".staging_{report_date}.json"

    subprocess.run(
        [
            sys.executable,
            "/opt/airflow/jobs/gold_report.py",
            report_date,
            str(output)
        ],
        cwd=REPO,
        check=True
    )

    return str(output)


def validate_daily_data(ti):

    path = ti.xcom_pull(
        task_ids="collect_daily_data"
    )

    report = json.loads(Path(path).read_text())

    if report["valid_records"] <= 0:
        raise ValueError("No valid records")

    if not 0 <= report["data_quality"] <= 100:
        raise ValueError("Invalid data quality")

    return path


def calculate_traffic_kpis(ti):

    path = ti.xcom_pull(
        task_ids="validate_data"
    )

    report = json.loads(Path(path).read_text())

    if not 0 <= report["average_speed"] <= 300:
        raise ValueError("Invalid average speed")

    if report["total_vehicles"] < 0:
        raise ValueError("Invalid vehicle count")

    print("Traffic KPIs:", report["average_speed"],
          report["total_vehicles"])

    return path


def generate_report(ti):

    path = ti.xcom_pull(
        task_ids="calculate_traffic_kpis"
    )

    report = json.loads(Path(path).read_text())

    report["generated_at"] = pendulum.now("UTC").isoformat()

    Path(path).write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    return path


def save_report(ti):

    path = Path(
        ti.xcom_pull(task_ids="generate_report")
    )

    report = json.loads(path.read_text())

    destination = REPORTS / (
        f"traffic_report_{report['report_date']}.json"
    )

    path.replace(destination)

    print(f"Daily report saved: {destination}")

    return str(destination)


with DAG(
    dag_id="traffic_daily_report",
    description="Daily reporting from Hudi Gold",
    default_args={
        "owner": "imane",
        "retries": 1,
        "retry_delay": timedelta(minutes=5)
    },
    start_date=pendulum.datetime(
        2026, 12, 17, tz="UTC"
    ),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["traffic", "reporting", "hudi"]
) as dag:

    collect = PythonOperator(
        task_id="collect_daily_data",
        python_callable=collect_daily_data
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_daily_data
    )

    calculate = PythonOperator(
        task_id="calculate_traffic_kpis",
        python_callable=calculate_traffic_kpis
    )

    generate = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report
    )

    save = PythonOperator(
        task_id="save_report",
        python_callable=save_report
    )

    collect >> validate >> calculate >> generate >> save
