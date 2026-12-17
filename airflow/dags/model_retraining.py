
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
    dag_id="traffic_model_retraining",
    description="Automatic traffic model retraining",
    default_args=default_args,
    start_date=pendulum.datetime(
        2026, 12, 17, tz="Africa/Casablanca"
    ),
    schedule="@weekly",
    catchup=False,
    max_active_runs=1,
    tags=["traffic", "machine-learning"],
) as dag:

    load_data = EmptyOperator(
        task_id="load_gold_data"
    )

    preprocess = EmptyOperator(
        task_id="preprocess_data"
    )

    train_model = EmptyOperator(
        task_id="train_model"
    )

    evaluate_model = EmptyOperator(
        task_id="evaluate_model"
    )

    save_model = EmptyOperator(
        task_id="save_model"
    )

    load_data >> preprocess >> train_model >> evaluate_model >> save_model
