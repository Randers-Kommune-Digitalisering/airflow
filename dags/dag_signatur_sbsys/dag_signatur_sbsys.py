import pendulum
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from dag_signatur_sbsys.process_signatur_sbsys import process_uploads
from dag_signatur_sbsys.sbsys_client import SbsysClient
from dag_signatur_sbsys.sd_client import SDClient
from utils.config import DEFAULT_DAG_ARGS


def run_signatur_sbsys() -> None:
    """
    Create the SD, SBSYS, and database clients and process pending uploads.
    """
    sd_client = SDClient(BaseHook.get_connection("sd_silkeborgdata"))
    personaleweb_connection = BaseHook.get_connection("sd_personaleweb")
    if not personaleweb_connection.login or not personaleweb_connection.password:
        raise ValueError("SD Personaleweb login and password are required")
    personaleweb_credentials = (personaleweb_connection.login, personaleweb_connection.password)
    sbsys_client = SbsysClient(BaseHook.get_connection("sbsys_api_prod"))
    database_hook = PostgresHook(postgres_conn_id="sbsys_ekstern")
    process_uploads(
        sd_client=sd_client, sbsys_client=sbsys_client, database_hook=database_hook,
        personaleweb_credentials=personaleweb_credentials,
    )


with DAG(
    dag_id="signatur_sbsys",
    start_date=pendulum.datetime(2026, 12, 7, tz="Europe/Copenhagen"),
    schedule="0 18 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_DAG_ARGS,
    description="Process pending Signatur uploads and journalise them in SBSYS",
    tags=["signatur", "sbsys"],
) as dag:
    PythonOperator(
        task_id="process_uploads",
        python_callable=run_signatur_sbsys,
        do_xcom_push=False,
        show_return_value_in_logs=False,
    )
