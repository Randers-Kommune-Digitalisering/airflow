import logging
import json
import os
import redis

from typing import Any

from utils.kombit import TempClientCert
from dag_eindkomst_income_report.eindkomst_data import (
    extract_cpr_se_pairs_from_txt,
    extract_eindkomst_rows,
    write_eindkomst_report_excel_bytes
)

logger = logging.getLogger(__name__)
REDIS_TTL_SECONDS = 180
PROGRESS_TTL_SECONDS = 3600


def process_eindkomst(
        run_id: str,
        start_month: str,
        end_month: str,
        skat_client_config: dict[str, str],
        columns: list[str],
        fields: dict[str, str],
        column_descriptions: dict[str, str]
    ) -> None:
    """
    Process the eIndkomst report. Get input file, extract CPR/SE pairs, and generate the report.

    param run_id: The Airflow run ID.
    param start_month: The start month for the report in YYYYMM format.
    param end_month: The end month for the report in YYYYMM format.
    param skat_client_config: SKAT client configuration dictionary.
    param columns: List of report columns.
    param fields: Mapping of report fields to blanket field IDs.
    param column_descriptions: Mapping of report columns to field names.
    """

    logger.info("Starting eIndkomst processing")

    # Get input file from Redis
    r = redis.from_url(os.environ["AIRFLOW__CELERY__BROKER_URL"], db=1)

    pipe = r.pipeline()
    pipe.getdel(f"eindkomst:input:{run_id}")
    pipe.getdel(f"eindkomst:input_name:{run_id}")
    input_bytes, _ = pipe.execute()

    if not input_bytes:
        raise ValueError(f"Input file for run_id={run_id} missing or expired in Redis.")

    # Extract CPR/SE pairs from the input file
    cpr_se_pairs = extract_cpr_se_pairs_from_txt(content=input_bytes)
    logger.info(f"Extracted {len(cpr_se_pairs)} CPR/SE pairs ({len({cpr for cpr, _ in cpr_se_pairs})} unique CPRs) from eIndkomst input.")

    # Initialize .NET in the task child; Airflow forks after importing DAG modules.
    from kombit_client.integrations.sf0770a import SKATForwardEIndkomstClient

    rows: list[dict[str, Any]] = []
    # Use a temporary client certificate for authentication with the SKAT client.
    with TempClientCert() as certificate:
        client = SKATForwardEIndkomstClient(
            virksomhed_se_nummer_identifikator=skat_client_config["virksomhed_se_nummer_identifikator"],
            abonnement_type_kode=skat_client_config["abonnement_type_kode"],
            abonnent_type_kode=skat_client_config["abonnent_type_kode"],
            adgang_formaal_type_kode=skat_client_config["adgang_formaal_type_kode"],
            client_certificate_file_path=certificate,
        )
        se_numbers_by_cpr: dict[str, list[str]] = {}
        for cpr, se_number in cpr_se_pairs:
            se_numbers_by_cpr.setdefault(cpr, []).append(se_number)

        total_cprs = len(se_numbers_by_cpr)
        progress_key = f"eindkomst:progress:{run_id}"
        r.setex(progress_key, PROGRESS_TTL_SECONDS, json.dumps({"completed": 0, "total": total_cprs}))

        # Look up eIndkomst information for each CPR and associated SE numbers
        for index, (cpr, se_numbers) in enumerate(se_numbers_by_cpr.items(), start=1):
            logger.info(f"Processing eIndkomst CPR {index}/{total_cprs}")
            if "" in se_numbers:
                rows.append({"CPR": cpr})
            if any(se_numbers):
                # Fetch once per CPR, then filter for each requested SE number.
                payload = client.indkomstoplysninger_laes(
                    person_civil_registration_identifier=cpr,
                    soege_aar_maaned_fra_kode=start_month,
                    soege_aar_maaned_til_kode=end_month,
                )
                for se_number in se_numbers:
                    if se_number:
                        rows.extend(extract_eindkomst_rows(payload=payload, cpr=cpr, se_number=se_number, report_fields=fields))

            r.setex(progress_key, PROGRESS_TTL_SECONDS, json.dumps({"completed": index, "total": total_cprs}))

    # Write the eIndkomst report to an Excel file in memory
    output_bytes = write_eindkomst_report_excel_bytes(rows=rows, columns=columns, column_descriptions=column_descriptions)
    output_mimetype = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    output_filename = f"eIndkomst_skat_{start_month}_til_{end_month}.xlsx"

    # Store the output in Redis with a TTL for later retrieval
    out_pipe = r.pipeline()
    out_pipe.setex(f"eindkomst:output:{run_id}", REDIS_TTL_SECONDS, output_bytes)
    out_pipe.setex(f"eindkomst:output_name:{run_id}", REDIS_TTL_SECONDS, output_filename)
    out_pipe.setex(f"eindkomst:output_mime:{run_id}", REDIS_TTL_SECONDS, output_mimetype)
    out_pipe.execute()

    logger.info("Finished eIndkomst processing")
