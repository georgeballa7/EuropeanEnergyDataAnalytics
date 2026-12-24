"""Refresh SMARD every day and publish the complete validated history."""

from datetime import timedelta

import boto3
import pendulum
from airflow.sdk import DAG, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from config.settings import get_aws_settings
from src.transformation.run_smard_pipeline import SMARD_START_DATE, prepare_smard_run, publish_smard_run
from src.utils.slack_notifications import notify_slack_failure


with DAG(
    dag_id="smard_market_pipeline",
    start_date=pendulum.datetime(
        SMARD_START_DATE.year, SMARD_START_DATE.month, SMARD_START_DATE.day, tz="Europe/Berlin",
    ),
    schedule="0 16 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=15),
        "on_failure_callback": notify_slack_failure,
    },
    tags=["energy", "smard", "aws", "quarter-hour"],
) as smard_market_pipeline:

    @task
    def prepare_history() -> str:
        context = get_current_context()
        dag_run = context["dag_run"]
        bucket, region = get_aws_settings()
        s3 = boto3.Session(region_name=region).client("s3")
        key = prepare_smard_run(dag_run.run_after, context["run_id"], bucket, s3)
        if key is None:
            raise AirflowSkipException(f"Run does not extend the active SMARD period since {SMARD_START_DATE}")
        return key

    @task
    def validate_and_publish(plan_key: str) -> None:
        bucket, region = get_aws_settings()
        session = boto3.Session(region_name=region)
        publish_smard_run(plan_key, bucket, session.client("s3"), session.client("glue"), session.client("athena"))

    validate_and_publish(prepare_history())
