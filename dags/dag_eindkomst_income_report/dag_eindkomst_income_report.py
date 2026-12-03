from pendulum import datetime, timezone
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.exceptions import AirflowFailException

from utils.config import DEFAULT_DAG_ARGS
from dag_eindkomst_income_report.process_eindkomst import process_eindkomst

dag_args = DEFAULT_DAG_ARGS.copy()
dag_args["retries"] = 0
month_pattern = r"^[0-9]{4}(0[1-9]|1[0-2])$"


def get_config_start_processing(**context) -> None:
    """
    Get configuration, DAG parameters, input file and start processing for eIndkomst report.

    param context: Airflow context dictionary containing runtime information.
    """
    # Get and validate SKAT client configuration
    skat_client_config = Variable.get("skat_client_config", deserialize_json=True)
    if not isinstance(skat_client_config, dict):
        raise AirflowFailException("SKAT client configuration must be a JSON object.")

    required_skat_keys = (
        ("virksomhed_se_nummer_identifikator", 8),
        ("abonnement_type_kode", 4),
        ("abonnent_type_kode", 4),
        ("adgang_formaal_type_kode", 3),
    )
    missing_skat_keys = [key for key, _ in required_skat_keys if key not in skat_client_config]
    if missing_skat_keys:
        raise AirflowFailException(
            f"SKAT client configuration is missing required keys: {', '.join(missing_skat_keys)}"
        )
    for key, length in required_skat_keys:
        value = skat_client_config[key]
        if not isinstance(value, str) or len(value) != length or not value.isascii() or not value.isdigit():
            raise AirflowFailException(f"SKAT client configuration {key} must be a {length}-digit string.")

    # Get and validate eIndkomst report configuration
    config = Variable.get("eindkomst_report_config", deserialize_json=True)
    if not isinstance(config, dict):
        raise AirflowFailException("eIndkomst report configuration must be a JSON object.")

    columns = config.get("report_columns")
    field_mapping = config.get("report_field_to_blanket_field_id")
    column_descriptions = config.get("report_column_to_field_name")
    if not all((
        isinstance(columns, list) and all(isinstance(column, str) for column in columns),
        isinstance(config.get("report_field_to_blanket_field_id"), dict),
        isinstance(config.get("report_column_to_field_name"), dict),
    )):
        raise AirflowFailException(
            "eIndkomst report configuration must be a JSON object with report_columns "
            "(list of strings), report_field_to_blanket_field_id (object), and "
            "report_column_to_field_name (object)."
        )
    fields = {column: field_mapping[name] for column, name in column_descriptions.items()}

    # Get the Airflow run ID for this execution
    run_id = context["run_id"]

    process_eindkomst(
        run_id=run_id,
        start_month=context["params"]["start_month"],
        end_month=context["params"]["end_month"],
        skat_client_config=skat_client_config,
        columns=columns,
        fields=fields,
        column_descriptions=column_descriptions
    )


with DAG(
    dag_id="eindkomst_income_report",
    start_date=datetime(year=2026, month=11, day=16, tz=timezone("Europe/Copenhagen")),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=dag_args,
    description="Generates an eIndkomst tax income report from a CPR text file",
    tags=["eindkomst", "serviceplatform", "skat", "excel"],
    params={
        "start_month": Param(type="string", minLength=6, maxLength=6, pattern=month_pattern, description="Start month YYYYMM"),
        "end_month": Param(type="string", minLength=6, maxLength=6, pattern=month_pattern, description="End month YYYYMM"),
    },
) as dag:

    run_eindkomst = PythonOperator(
        task_id="process_eindkomst_task",
        python_callable=get_config_start_processing,
        do_xcom_push=False
    )
