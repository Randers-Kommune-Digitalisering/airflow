from airflow import DAG
from airflow.operators.python import PythonOperator
from pendulum import datetime, timezone
from airflow.models.param import Param
from airflow.models import Variable
from airflow.exceptions import AirflowFailException

from utils.config import DEFAULT_DAG_ARGS
from dag_arbejdsfortjeneste.process_arbejdsfortjeneste import process_arbejdsfortjeneste

dag_args = DEFAULT_DAG_ARGS.copy()
dag_args["retries"] = 0
month_pattern = r"^[0-9]{4}(0[1-9]|1[0-2])$"


def get_config_start_processing(**context) -> None:
    # Get and validate the SKAT client configuration
    skat_client_config = Variable.get("skat_client_config", deserialize_json=True)
    if not isinstance(skat_client_config, dict):
        raise AirflowFailException("SKAT client configuration must be a JSON object.")

    required_skat_keys = (
        ("virksomhed_se_nummer_identifikator", 8),
        ("abonnement_type_kode", 4),
        ("abonnent_type_kode", 4),
        ("adgang_formaal_type_kode", 3),
    )
    missing_keys = [key for key, _ in required_skat_keys if not skat_client_config.get(key)]
    if missing_keys:
        raise AirflowFailException(
            f"SKAT client configuration is missing required keys: {', '.join(missing_keys)}"
        )
    for key, length in required_skat_keys:
        value = skat_client_config[key]
        if not isinstance(value, str) or len(value) != length or not value.isascii() or not value.isdigit():
            raise AirflowFailException(f"SKAT client configuration {key} must be a {length}-digit string.")

    # Get and validate the Arbejdsfortjeneste report configuration
    report_config = Variable.get("arbejdsfortjeneste_report_config", deserialize_json=True)
    if not isinstance(report_config, dict):
        raise AirflowFailException("Arbejdsfortjeneste report configuration must be a JSON object.")

    mapping_keys = ("report_field_to_blanket_field_id", "income_type_code_to_label")
    list_keys = (
        "required_fields_from_blanket_16001",
        "change_report_key_columns",
        "change_report_numeric_fields",
    )
    for key in mapping_keys:
        value = report_config.get(key)
        if not isinstance(value, dict) or not all(
            isinstance(name, str) and isinstance(field, str) for name, field in value.items()
        ):
            raise AirflowFailException(f"Arbejdsfortjeneste report configuration {key} must be a string mapping.")
    for key in list_keys:
        value = report_config.get(key)
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise AirflowFailException(f"Arbejdsfortjeneste report configuration {key} must be a list of strings.")
    if not report_config["change_report_key_columns"] or not report_config["change_report_numeric_fields"]:
        raise AirflowFailException("Change report key columns and numeric fields must not be empty.")

    # Get the Airflow run ID for this execution
    run_id = context["run_id"]

    process_arbejdsfortjeneste(
        run_id=run_id,
        start_month=context["params"]["start_month"],
        end_month=context["params"]["end_month"],
        skat_client_config=skat_client_config,
        report_fields=report_config["report_field_to_blanket_field_id"],
        required_fields=report_config["required_fields_from_blanket_16001"],
        income_type_code_to_label=report_config["income_type_code_to_label"],
        key_columns=report_config["change_report_key_columns"],
        numeric_fields=report_config["change_report_numeric_fields"],
    )


with DAG(
    dag_id="arbejdsfortjeneste_indkomst_report",
    start_date=datetime(year=2026, month=7, day=6, tz=timezone("Europe/Copenhagen")),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=dag_args,
    description="Generates an income change report from an uploaded CPR Excel file",
    tags=["arbejdsfortjeneste", "serviceplatform", "skat", "excel"],
    params={
        "start_month": Param(
            type="string",
            minLength=6,
            maxLength=6,
            pattern=month_pattern,
            description="Påkrævet startmåned i format YYYYMM, fx 202604",
        ),
        "end_month": Param(
            type="string",
            minLength=6,
            maxLength=6,
            pattern=month_pattern,
            description="Påkrævet slutmåned i format YYYYMM, fx 202606",
        ),
    },
) as dag:

    run_arbejdsfortjeneste = PythonOperator(
        task_id="process_arbejdsfortjeneste_task",
        python_callable=get_config_start_processing,
        do_xcom_push=False
    )
