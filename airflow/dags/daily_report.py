
from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator


default_args = {
    "owner": "imane",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="traffic_daily_report",
    description="Daily traffic analysis and reporting",
    default_args=default_args,
    start_date=pendulum.datetime(
        2026, 12, 17, tz="Africa/Casablanca"
    ),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["traffic", "reporting"],
) as dag:

    collect_data = EmptyOperator(
        task_id="collect_daily_data"
    )

    validate_data = EmptyOperator(
        task_id="validate_data"
    )

    calculate_kpis = EmptyOperator(
        task_id="calculate_traffic_kpis"
    )

    generate_report = EmptyOperator(
        task_id="generate_report"
    )

    save_report = EmptyOperator(
        task_id="save_report"
    )

    collect_data >> validate_data >> calculate_kpis >> generate_report >> save_report
