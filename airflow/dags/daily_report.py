
import json
from pathlib import Path
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

from traffic_utils.reporting import (
    validate_data,
    calculate_kpis
)


def collect_daily_data():
    # Temporary demonstration dataset.
    # Replace with the real Gold data source.
    return [
        {"road": "R1", "speed": 20, "vehicles": 40},
        {"road": "R1", "speed": 30, "vehicles": 20},
        {"road": "R2", "speed": 55, "vehicles": 15},
        {"road": "R3", "speed": 45, "vehicles": 25}
    ]


def check_data_quality(ti):
    records = ti.xcom_pull(
        task_ids="collect_daily_data"
    )

    valid_records = validate_data(records)

    return {
        "records": valid_records,
        "quality_percentage": round(
            len(valid_records) / len(records) * 100, 2
        )
    }


def compute_kpis(ti):
    data = ti.xcom_pull(
        task_ids="validate_data"
    )

    result = calculate_kpis(data["records"])

    result["data_quality"] = data["quality_percentage"]

    return result


def generate_daily_report(ti, **context):
    kpis = ti.xcom_pull(
        task_ids="calculate_traffic_kpis"
    )

    return {
        "report_date": context["ds"],
        "data_source": "demo",
        **kpis
    }


def save_daily_report(ti):
    report = ti.xcom_pull(
        task_ids="generate_report"
    )

    directory = Path("/opt/airflow/reports")
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / (
        f"traffic_report_{report['report_date']}.json"
    )

    path.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print(f"Report saved: {path}")

    return str(path)


with DAG(
    dag_id="traffic_daily_report",
    description="Daily traffic analysis and reporting",
    default_args={
        "owner": "imane",
        "retries": 1,
        "retry_delay": timedelta(minutes=5)
    },
    start_date=pendulum.datetime(
        2026, 12, 17, tz="Africa/Casablanca"
    ),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["traffic", "reporting"],
) as dag:

    collect = PythonOperator(
        task_id="collect_daily_data",
        python_callable=collect_daily_data
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=check_data_quality
    )

    calculate = PythonOperator(
        task_id="calculate_traffic_kpis",
        python_callable=compute_kpis
    )

    generate = PythonOperator(
        task_id="generate_report",
        python_callable=generate_daily_report
    )

    save = PythonOperator(
        task_id="save_report",
        python_callable=save_daily_report
    )

    collect >> validate >> calculate >> generate >> save
