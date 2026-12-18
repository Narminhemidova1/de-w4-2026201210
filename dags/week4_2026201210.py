from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT = "/home/Nermin/de-w4-2026201210"
PY = PROJECT + "/.venv/bin/python"

default_args = {
    "retries": 3,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="week4_2026201210",
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 11, 7),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["week4"],
) as dag:
    extract = BashOperator(
        task_id="extract",
        bash_command="cd " + PROJECT + " && " + PY + " src/extract.py {{ ds }}",
    )
    transform = BashOperator(
        task_id="transform",
        bash_command="cd " + PROJECT + " && " + PY + " src/transform.py {{ ds }}",
    )
    load = BashOperator(
        task_id="load",
        bash_command="cd " + PROJECT + " && " + PY + " src/load.py {{ ds }}",
    )

    extract >> transform >> load
