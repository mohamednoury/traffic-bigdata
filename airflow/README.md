
# Airflow Orchestration

## Overview

This module manages the scheduling and orchestration
of the traffic Big Data pipeline using Apache Airflow.

## DAGs

### Traffic Model Retraining

DAG ID: traffic_model_retraining

Schedule: Weekly

Tasks:
- Load Gold layer data
- Preprocess data
- Retrain the machine learning model
- Evaluate model performance
- Save the validated model

### Daily Traffic Report

DAG ID: traffic_daily_report

Schedule: Daily

Tasks:
- Collect daily traffic data
- Validate data quality
- Calculate traffic KPIs
- Generate the daily report
- Save the report

## Current Status

- Initial DAG structure implemented
- Task dependencies defined
- Scheduling configured
- Retry policy configured
- Placeholder tasks used for initial development

## Next Steps

- Configure Airflow with Docker
- Test DAG execution
- Integrate MinIO and Apache Hudi
- Connect the machine learning pipeline
- Implement traffic KPI calculation
- Integrate PostgreSQL reporting
- Perform integration tests
