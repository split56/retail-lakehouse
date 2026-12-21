
import os
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

ROOT = Path(
    os.environ["RETAIL_PROJECT_ROOT"]
)

PYTHON = str(ROOT / ".venv" / "bin" / "python")

ENV = {
    "LAKEHOUSE_WAREHOUSE": os.environ["LAKEHOUSE_WAREHOUSE"],
    "BATCH_ID": "{{ params.batch_id }}"
}

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30)
}


def execute(task_id, command):

    return BashOperator(
        task_id=task_id,
        bash_command=f'set -e; "{PYTHON}" {command}',
        cwd=str(ROOT),
        env=ENV,
        append_env=True,
        skip_on_exit_code=None
    )


with DAG(
    dag_id="retail_lakehouse",
    description="Retail batch lakehouse pipeline",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "batch_id": Param(
            "historical_100k",
            type="string",
            pattern="^[A-Za-z0-9_-]+$"
        )
    },
    tags=["retail", "iceberg", "spark"]

) as dag:

    setup = execute(
        "setup_tables",
        '-m orchestration.execute_stage setup "$BATCH_ID"'
    )

    bronze = execute(
        "ingest_bronze",
        '-m orchestration.execute_stage bronze "$BATCH_ID"'
    )

    quality_bronze = execute(
        "quality_bronze",
        '-m orchestration.execute_stage quality_bronze "$BATCH_ID"'
    )

    bronze_reconcile = execute(
        "bronze_reconcile",
        '-m quality.reconcile_bronze "$BATCH_ID"'
    )

    silver = execute(
        "transform_silver",
        '-m orchestration.execute_stage silver "$BATCH_ID"'
    )

    quality_silver = execute(
        "quality_silver",
        '-m orchestration.execute_stage quality_silver "$BATCH_ID"'
    )

    gold = execute(
        "build_gold",
        '-m orchestration.execute_stage gold "$BATCH_ID"'
    )

    quality_gold = execute(
        "quality_gold",
        '-m orchestration.execute_stage quality_gold "$BATCH_ID"'
    )

    (
        setup
        >> bronze
        >> quality_bronze
        >> bronze_reconcile
        >> silver
        >> quality_silver
        >> gold
        >> quality_gold
    )
