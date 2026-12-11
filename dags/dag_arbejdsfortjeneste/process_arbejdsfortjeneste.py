import logging
import json
import pandas as pd
import io
import os
import redis
from airflow.exceptions import AirflowFailException
from dag_arbejdsfortjeneste.arbejdsfortjeneste_data import (
    build_diff_table,
    extract_cprs,
    extract_rows_from_serviceplatform_response,
    iter_months,
    write_arbejdsfortjeneste_report_excel_bytes,
)
logger = logging.getLogger(__name__)
REDIS_TTL_SECONDS = 180
PROGRESS_TTL_SECONDS = 3600


def process_arbejdsfortjeneste(
    run_id: str,
    start_month: str,
    end_month: str,
    skat_client_config: dict[str, str],
    report_fields: dict[str, str],
    required_fields: list[str],
    income_type_code_to_label: dict[str, str],
    key_columns: list[str],
    numeric_fields: list[str],
) -> None:
    """
    Process uploaded Arbejdsfortjeneste CPR input and make the report available for download.

    :param run_id: Airflow run ID used to locate the uploaded file and store the report.
    :param start_month: First month in YYYYMM format.
    :param end_month: Last month in YYYYMM format.
    :param skat_client_config: Validated SKAT client configuration.
    :param report_fields: Report columns mapped to blanket field identifiers.
    :param required_fields: Income fields required for a report row.
    :param income_type_code_to_label: Labels for income type codes.
    :param key_columns: Columns used to compare months.
    :param numeric_fields: Numeric columns used for monthly changes.
    """
    logger.info("Starting to process arbejdsfortjeneste data...")

    # Get input file from Redis
    redis_client = redis.from_url(os.environ["AIRFLOW__CELERY__BROKER_URL"], db=1)
    pipe = redis_client.pipeline()
    pipe.getdel(f"arbejdsfortjeneste:input:{run_id}")
    pipe.getdel(f"arbejdsfortjeneste:input_name:{run_id}")
    content_bytes, _ = pipe.execute()

    if not content_bytes:
        raise ValueError(f"Input file for run_id {run_id} is missing or expired in Redis.")

    try:
        # Expected input file format: an Excel sheet where CPR numbers are in the "Cprnr." column
        cpr_col_name = "Cprnr."
        df = pd.read_excel(
            io.BytesIO(content_bytes),
            engine="openpyxl",
            dtype={cpr_col_name: str},
            sheet_name=0,
        )

        cpr_list = extract_cprs(df=df, column=cpr_col_name)
        if not cpr_list:
            raise AirflowFailException("No CPR values found in the Excel file")

        total_cprs = len(cpr_list)
        progress_key = f"arbejdsfortjeneste:progress:{run_id}"
        redis_client.setex(progress_key, PROGRESS_TTL_SECONDS, json.dumps({"completed": 0, "total": total_cprs}))

        months = list(iter_months(start_yyyymm=start_month, end_yyyymm=end_month))

        logger.info(f"Arbejdsfortjeneste date range: {start_month} -> {end_month} (months: {', '.join(months)})")

        # Get columns from the report and map them to the corresponding blanket field IDs
        # This ensures that the report includes all relevant fields and that they are correctly labeled
        base_cols = [
            "cpr",
            "VirksomhedSENummerIdentifikator",
            "IndkomstPersonGruppeDispositionDato",
            "AngivelsePeriode",
            *report_fields,
        ]

        # If a lookup fails, add an empty row so the CPR still appears in the report
        def _placeholder_row(for_cpr: str) -> dict:
            return {
                "cpr": for_cpr,
                "VirksomhedSENummerIdentifikator": None,
                "IndkomstPersonGruppeDispositionDato": None,
                "AngivelsePeriode": None,
                **{k: None for k in report_fields},
            }

        all_diff: list[pd.DataFrame] = []
        all_indkomst_rows: list[dict] = []

        from utils.kombit import TempClientCert
        from kombit_client.integrations.sf0770a import SKATForwardEIndkomstClient  # Import lazily to avoid Airflow freezing issue

        # Create a temporary client certificate file for Serviceplatform calls
        with TempClientCert() as client_cert_path:
            skat_client = SKATForwardEIndkomstClient(
                virksomhed_se_nummer_identifikator=skat_client_config["virksomhed_se_nummer_identifikator"],
                abonnement_type_kode=skat_client_config["abonnement_type_kode"],
                abonnent_type_kode=skat_client_config["abonnent_type_kode"],
                adgang_formaal_type_kode=skat_client_config["adgang_formaal_type_kode"],
                client_certificate_file_path=client_cert_path,
            )

            for idx, cpr in enumerate(cpr_list):
                logger.info(f"Processing CPR {idx + 1}/{total_cprs}")

                try:
                    # Fetch data for the full month range for the Indkomstoplysninger sheet
                    range_payload = skat_client.indkomstoplysninger_laes(
                        person_civil_registration_identifier=cpr,
                        soege_aar_maaned_fra_kode=start_month,
                        soege_aar_maaned_til_kode=end_month,
                    )
                    rows_range, _ = extract_rows_from_serviceplatform_response(
                        payload=range_payload,
                        report_fields=report_fields,
                        required_fields=required_fields,
                        income_type_code_to_label=income_type_code_to_label,
                    )
                    rows_range = rows_range or [_placeholder_row(for_cpr=cpr)]
                except Exception as e:
                    logger.error(f"Failed range fetch for CPR {idx + 1}/{total_cprs}: {e}")
                    rows_range = [_placeholder_row(for_cpr=cpr)]

                # Add the full-range income rows to the main list for the Indkomstoplysninger sheet
                all_indkomst_rows.extend(
                    sorted(
                        rows_range,
                        key=lambda row: (not row.get("AngivelsePeriode"), row.get("AngivelsePeriode") or ""),
                    )
                )

                # Add an empty separator row between CPR groups in the Excel output
                if idx != total_cprs - 1:
                    all_indkomst_rows.append({col: None for col in base_cols})

                # Fetch each month separately so we can compare one month to the next
                rows_by_month: dict[str, list[dict]] = {}
                for month in months:
                    try:
                        month_payload = skat_client.indkomstoplysninger_laes(
                            person_civil_registration_identifier=cpr,
                            soege_aar_maaned_fra_kode=month,
                            soege_aar_maaned_til_kode=month,
                        )
                        month_rows, _ = extract_rows_from_serviceplatform_response(
                            payload=month_payload,
                            report_fields=report_fields,
                            required_fields=required_fields,
                            income_type_code_to_label=income_type_code_to_label,
                        )
                        rows_by_month[month] = month_rows or [_placeholder_row(for_cpr=cpr)]
                    except Exception as e:
                        logger.error(f"Failed month fetch for CPR {idx + 1}/{total_cprs} ({month}): {e}")
                        rows_by_month[month] = [_placeholder_row(for_cpr=cpr)]

                # Compare each month with the previous month and collect the differences
                for month_idx in range(1, len(months)):
                    prev_month = months[month_idx - 1]
                    curr_month = months[month_idx]

                    df_prev = pd.DataFrame(rows_by_month[prev_month], columns=base_cols)
                    df_curr = pd.DataFrame(rows_by_month[curr_month], columns=base_cols)
                    all_diff.append(build_diff_table(
                        df_prev=df_prev,
                        df_curr=df_curr,
                        prev_month=prev_month,
                        curr_month=curr_month,
                        key_columns=key_columns,
                        numeric_fields=numeric_fields,
                    ))

                redis_client.setex(
                    progress_key,
                    PROGRESS_TTL_SECONDS,
                    json.dumps({"completed": idx + 1, "total": total_cprs}),
                )

        # Create a DataFrame for full-range income rows
        indkomst_df = pd.DataFrame(all_indkomst_rows, columns=base_cols)

        # Create a DataFrame for month-to-month differences, or an empty DataFrame if no differences were found
        diff_cols = [
            "FraMåned",
            "TilMåned",
            *key_columns,
            "Felt",
            "Sidste måned",
            "Denne måned",
            "Indikator",
            "Ændring",
        ]
        final_diff = pd.concat(all_diff, ignore_index=True) if all_diff else pd.DataFrame(columns=diff_cols)

        excel_bytes = write_arbejdsfortjeneste_report_excel_bytes(indkomst_df=indkomst_df, diff_df=final_diff)
        excel_mimetype = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

        # Build the report filename from the selected month range
        report_filename = f"Arbejdsfortjeneste_{start_month}_til_{end_month}.xlsx"

        # Store the generated Excel report in Redis with a TTL for later retrieval
        out_pipe = redis_client.pipeline()
        out_pipe.setex(f"arbejdsfortjeneste:output:{run_id}", REDIS_TTL_SECONDS, excel_bytes)
        out_pipe.setex(f"arbejdsfortjeneste:output_name:{run_id}", REDIS_TTL_SECONDS, report_filename)
        out_pipe.setex(f"arbejdsfortjeneste:output_mime:{run_id}",REDIS_TTL_SECONDS, excel_mimetype)
        out_pipe.execute()

        logger.info("Arbejdsfortjeneste processing completed successfully.")

    except Exception as e:
        raise AirflowFailException("Failed to process arbejdsfortjeneste report") from e
