"""Opt-in bounded orchestration of deployed jobs. Uses workload identities on the runner."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator


with DAG(
    "p7_managed_validation",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "day": Param(type="string", format="date"),
        "digest": Param(type="string", pattern="^[a-f0-9]{64}$"),
    },
    default_args={"owner": "data-platform", "retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:

    def step(name, extra=""):
        return BashOperator(
            task_id=name,
            cwd="/opt/p7",
            append_env=True,
            env={
                "P7_DAY": "{{ params.day }}",
                "P7_DIGEST": "{{ params.digest }}",
                "P7_INVOCATION": "{{ run_id }}",
                "P7_ATTEMPT": "{{ ti.try_number }}",
            },
            bash_command=f'exec /opt/p7-env/bin/python -m cloud.workflow {name} --day "$P7_DAY" --digest "$P7_DIGEST" {extra}',
            execution_timeout=timedelta(minutes=55),
            do_xcom_push=False,
        )

    prepare = step("prepare")
    check = step("check_athena")
    warehouse = step(
        "warehouse", '--oracle "$P7_DATA_ROOT/controls/$P7_DAY/$P7_DIGEST/oracle.json"'
    )
    prepare >> check >> warehouse
    step("databricks", '--invocation "$P7_INVOCATION" --attempt "$P7_ATTEMPT"')
