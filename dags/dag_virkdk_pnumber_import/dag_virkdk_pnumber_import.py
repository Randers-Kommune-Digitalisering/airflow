import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from pendulum import datetime, timezone

from utils.config import DEFAULT_DAG_ARGS
from dag_virkdk_pnumber_import.process_virkdk_pnumber_import import process_virkdk_pnumber_import

logger = logging.getLogger(__name__)

dag_args = DEFAULT_DAG_ARGS.copy()
dag_args["retries"] = 0

with DAG(
    dag_id="dag_virkdk_pnumber_import",
    start_date=datetime(year=2026, month=8, day=6, tz=timezone("Europe/Copenhagen")),
    schedule="0 9 * * 1-5",
    catchup=False,
    max_active_runs=1,
    default_args=dag_args,
    description="Fetch P-numbers from Virk.dk into Airflow Variable virkdk_pnumbers.",
    tags=["virkdk", "pnumber", "api"],
) as dag:

    run_virkdk_pnumber_import = PythonOperator(
        task_id="run_virkdk_pnumber_import",
        python_callable=process_virkdk_pnumber_import,
        do_xcom_push=False
    )
