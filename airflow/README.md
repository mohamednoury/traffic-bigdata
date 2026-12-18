
# ISSE-06 — Apache Airflow Orchestration

## Responsibilities

- Daily traffic reporting.
- Data quality validation.
- Traffic KPI aggregation.
- Weekly Spark MLlib retraining.
- Model evaluation and candidate persistence.
- Automated DAG validation.

## Technologies

- Apache Airflow 2.10.5
- Apache Spark 3.5.5
- Apache Hudi
- MinIO
- Python
- Docker Compose

## Daily reporting

DAG: traffic_daily_report
Schedule: daily, UTC.

Reads the Hudi Gold snapshot:

s3a://trafic/gold/congestion

Filters records by day_utc, validates aggregated
measurements, computes traffic indicators and saves
a JSON report in airflow/reports.

The total vehicle count represents observations,
not necessarily unique vehicles.

## Model retraining

DAG: traffic_model_retraining
Schedule: weekly, UTC.

Reuses lakehouse.forecast.fit from the ML component.

The default training dataset is data/ml_history.csv.

The workflow validates the dataset, trains the model,
evaluates MAE and RMSE against the baseline and
persists a validated model candidate.

Model candidates and evaluation metrics are saved
in airflow/models.

The current ML component uses fixed chronological
training and testing periods. Retraining on new
periods requires updating those periods.

The task ID load_gold_data is retained for compatibility
with the initial DAG. It currently loads ML history CSV.

Candidate models are not automatically deployed to
the running streaming service.

## Integration prerequisites

The complete repository must contain the lakehouse
storage and forecast modules and data/ml_history.csv.

Kafka, MinIO and the lakehouse pipeline must be running.

For separate development worktrees, configure
TRAFFIC_REPO_PATH to point to the integrated repository.

Configure S3_ENDPOINT to reach the MinIO service.

## Start Airflow

docker compose -f airflow/docker-compose.yml up -d --build

Airflow UI: http://localhost:8080

## Validation

docker exec traffic-airflow airflow dags list

docker exec traffic-airflow airflow dags list-import-errors

## Trigger workflows

docker exec traffic-airflow airflow dags unpause traffic_daily_report

docker exec traffic-airflow airflow dags trigger traffic_daily_report

docker exec traffic-airflow airflow dags unpause traffic_model_retraining

docker exec traffic-airflow airflow dags trigger traffic_model_retraining

A specific reporting date can be supplied through
the DAG configuration using report_date (YYYY-MM-DD).

## Outputs

- Daily JSON traffic reports.
- Data quality indicators.
- Traffic KPIs.
- Spark ML model candidates.
- MAE and RMSE evaluation metrics.
- Airflow execution logs.

## Integration status

The initial demo reporting workflow was validated locally.

The Hudi reporting and ML integration require validation
against the complete team repository.

PostgreSQL and Grafana report ingestion depend on the
final shared integration architecture.
