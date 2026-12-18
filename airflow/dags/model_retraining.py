
import json
import os
import subprocess
import sys

from pathlib import Path
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator


REPO = Path(
    os.getenv("TRAFFIC_REPO", "/opt/traffic")
)

MODELS = Path("/opt/airflow/models")


def load_gold_data(dag_run):

    conf = dag_run.conf or {}

    history = Path(
        conf.get(
            "history_path",
            str(REPO / "data/ml_history.csv")
        )
    )

    if not history.is_file():
        raise FileNotFoundError(
            f"Training history missing: {history}"
        )

    return str(history)


def preprocess_data(ti):

    import csv

    path = ti.xcom_pull(
        task_ids="load_gold_data"
    )

    with open(path, encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        required = {
            "segment_id",
            "window_start",
            "mean_speed_kmh"
        }

        if not required.issubset(
            set(reader.fieldnames or [])
        ):
            raise ValueError(
                "Invalid training dataset schema"
            )

    return path


def train_model(ti, ts_nodash):

    history = ti.xcom_pull(
        task_ids="preprocess_data"
    )

    output = MODELS / ts_nodash

    subprocess.run(
        [
            sys.executable,
            "/opt/airflow/jobs/retrain_model.py",
            history,
            str(output)
        ],
        cwd=str(REPO),
        check=True
    )

    return str(output)


def evaluate_model(ti):

    directory = Path(
        ti.xcom_pull(task_ids="train_model")
    )

    metrics = json.loads(
        (directory / "metrics.json").read_text()
    )

    print("MAE:", metrics["mae_kmh"])
    print("RMSE:", metrics["rmse_kmh"])
    print("Baseline:", metrics["baseline_mae_kmh"])

    if not metrics["beats_baseline"]:
        raise ValueError(
            "Candidate does not improve the baseline"
        )

    return str(directory)


def save_model(ti):

    directory = Path(
        ti.xcom_pull(task_ids="evaluate_model")
    )

    if not (directory / "spark_model").exists():
        raise FileNotFoundError("Model artifact missing")

    metrics = json.loads(
        (directory / "metrics.json").read_text()
    )

    metrics["status"] = "validated_candidate"
    metrics["validated_at"] = pendulum.now("UTC").isoformat()

    manifest = MODELS / "latest_candidate.json"
    temporary = MODELS / ".latest_candidate.tmp"

    temporary.write_text(
        json.dumps(metrics, indent=4),
        encoding="utf-8"
    )

    temporary.replace(manifest)

    print(f"Validated candidate: {directory}")

    return str(manifest)


with DAG(
    dag_id="traffic_model_retraining",
    description="Weekly Spark MLlib model retraining",
    default_args={
        "owner": "imane",
        "retries": 1,
        "retry_delay": timedelta(minutes=5)
    },
    start_date=pendulum.datetime(
        2026, 12, 17, tz="UTC"
    ),
    schedule="@weekly",
    catchup=False,
    max_active_runs=1,
    tags=["traffic", "machine-learning"]
) as dag:

    load = PythonOperator(
        task_id="load_gold_data",
        python_callable=load_gold_data
    )

    preprocess = PythonOperator(
        task_id="preprocess_data",
        python_callable=preprocess_data
    )

    train = PythonOperator(
        task_id="train_model",
        python_callable=train_model
    )

    evaluate = PythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model
    )

    save = PythonOperator(
        task_id="save_model",
        python_callable=save_model
    )

    load >> preprocess >> train >> evaluate >> save
