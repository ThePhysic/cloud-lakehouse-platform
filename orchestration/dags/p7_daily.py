"""A finite publication for the Airflow data interval. Keep dbt in its own venv."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator


with DAG(
    "p7_daily_publication",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"delivery": Param("", type="string", pattern="^([a-f0-9]{64})?$")},
    default_args={"owner": "data-platform", "retries": 2, "retry_delay": timedelta(seconds=15)},
) as dag:
    env = {"P7_DAY": "{{ data_interval_start | ds }}", "P7_REQUESTED": "{{ params.delivery }}"}
    validate = BashOperator(
        task_id="verify_delivery",
        cwd="/opt/p7",
        append_env=True,
        env=env,
        bash_command='exec /opt/p7-env/bin/python -m orchestration.interval validate --root "$P7_DATA_ROOT" '
        '--day "$P7_DAY" --delivery "$P7_REQUESTED"',
        do_xcom_push=True,
        execution_timeout=timedelta(minutes=5),
    )
    publish = BashOperator(
        task_id="build_reconcile_publish",
        cwd="/opt/p7",
        append_env=True,
        env={**env, "P7_VERSION": "{{ ti.xcom_pull(task_ids='verify_delivery') }}"},
        bash_command='exec /opt/p7-env/bin/python -m orchestration.interval publish --root "$P7_DATA_ROOT" '
        '--day "$P7_DAY" --delivery "$P7_VERSION"',
        execution_timeout=timedelta(minutes=20),
    )
    validate >> publish
