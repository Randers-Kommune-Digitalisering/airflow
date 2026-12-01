import logging
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.operators.python import get_current_context
from utils.config_validation import get_missing_or_empty_keys, resolve_month_interval
from dags.utils.attachment_uid_imap_hook import AttachmentUidImapHook
from airflow.providers.smtp.hooks.smtp import SmtpHook

from dag_eindkomst.eindkomst_data import (
    extract_cpr_se_pairs_from_txt,
    extract_eindkomst_rows,
    get_eindkomst_report_config,
    write_eindkomst_report_excel_bytes,
)

logger = logging.getLogger(__name__)


def process_eindkomst() -> None:
    """Read CPRs from a text attachment and email the SKAT income report."""

    logger.info("Starting eIndkomst processing")

    skat_client_config = Variable.get("skat_client_config", deserialize_json=True)
    eindkomst_runtime_config = Variable.get("eindkomst_runtime_config", deserialize_json=True)
    if not isinstance(skat_client_config, dict):
        raise AirflowFailException("SKAT client configuration must be a JSON object.")
    if not isinstance(eindkomst_runtime_config, dict):
        raise AirflowFailException("eIndkomst runtime configuration must be a JSON object.")

    skat_required_keys = (
        "virksomhed_se_nummer_identifikator", "abonnement_type_kode",
        "abonnent_type_kode", "adgang_formaal_type_kode",
    )

    missing_skat_keys = get_missing_or_empty_keys(skat_client_config, skat_required_keys)
    if missing_skat_keys:
        raise AirflowFailException(
            f"SKAT client configuration is missing required keys: {', '.join(missing_skat_keys)}"
        )

    eindkomst_required_keys = ("recipient_emails",)
    missing_eindkomst_keys = get_missing_or_empty_keys(eindkomst_runtime_config, eindkomst_required_keys)
    if missing_eindkomst_keys:
        raise AirflowFailException(
            f"eIndkomst runtime configuration is missing required keys: {', '.join(missing_eindkomst_keys)}"
        )

    columns, fields, column_descriptions = get_eindkomst_report_config()
    start_month, end_month = resolve_month_interval()

    logger.info(f"eIndkomst date range: {start_month} -> {end_month}")

    recipients = eindkomst_runtime_config["recipient_emails"]
    virksomhed_se_nummer_identifikator = skat_client_config["virksomhed_se_nummer_identifikator"]
    abonnement_type_kode = skat_client_config["abonnement_type_kode"]
    abonnent_type_kode = skat_client_config["abonnent_type_kode"]
    adgang_formaal_type_kode = skat_client_config["adgang_formaal_type_kode"]

    with AttachmentUidImapHook(imap_conn_id="eindkomst_imap") as imap:
        matches = imap.retrieve_mail_attachments(
            r"(?i)^eindkomst.*\.txt$",  # Regex pattern to match eIndkomst input files
            check_regex=True,
            latest_only=True,
            mail_folder="INBOX",
            mail_filter="UNSEEN",  # Only retrieve unseen/new mails
            not_found_mode="raise",
        )
        uid = imap.matched_uid
        if uid is None:
            raise AirflowFailException("Could not identify the eIndkomst input mail for deletion.")

    filename, content_bytes = matches[0]
    logger.info(f"Found attachment: {filename} with size {len(content_bytes)} bytes")

    try:
        cpr_se_pairs = extract_cpr_se_pairs_from_txt(content=content_bytes)
        logger.info(f"Extracted {len(cpr_se_pairs)} CPR/SE pairs ({len({cpr for cpr, _ in cpr_se_pairs})} unique CPRs) from eIndkomst input.")

        from kombit_client.integrations.sf0770a import SKATForwardEIndkomstClient
        from utils.kombit import TempClientCert

        rows: list[dict[str, Any]] = []
        with TempClientCert() as certificate:
            client = SKATForwardEIndkomstClient(
                virksomhed_se_nummer_identifikator=virksomhed_se_nummer_identifikator,
                abonnement_type_kode=abonnement_type_kode,
                abonnent_type_kode=abonnent_type_kode,
                adgang_formaal_type_kode=adgang_formaal_type_kode,
                client_certificate_file_path=certificate,
            )
            se_numbers_by_cpr: dict[str, list[str]] = {}
            for cpr, se_number in cpr_se_pairs:
                se_numbers_by_cpr.setdefault(cpr, []).append(se_number)
            for index, (cpr, se_numbers) in enumerate(se_numbers_by_cpr.items(), start=1):
                logger.info(f"Processing eIndkomst CPR {index}/{len(se_numbers_by_cpr)}")
                if "" in se_numbers:
                    rows.append({"CPR": cpr})
                if not any(se_numbers):
                    continue
                # Fetch once per CPR, then filter for each requested SE number.
                payload = client.indkomstoplysninger_laes(
                    person_civil_registration_identifier=cpr,
                    soege_aar_maaned_fra_kode=start_month,
                    soege_aar_maaned_til_kode=end_month,
                )
                for se_number in se_numbers:
                    if se_number:
                        rows.extend(extract_eindkomst_rows(payload=payload, cpr=cpr, se_number=se_number, report_fields=fields))

        report_date = get_current_context()["logical_date"].in_timezone(
            get_current_context()["dag"].timezone
        ).date().isoformat()

        filename = f"eIndkomst_{start_month}_til_{end_month}_{report_date}.xlsx"

        # Create a temporary directory for the report file
        with TemporaryDirectory(prefix="eindkomst-report-") as temp_dir:
            report_path = Path(temp_dir) / filename
            report_path.write_bytes(
                write_eindkomst_report_excel_bytes(
                    rows=rows, columns=columns, column_descriptions=column_descriptions
                )
            )
            # Send the report via email using the SMTP hook
            with SmtpHook(smtp_conn_id="eindkomst_smtp") as smtp:
                smtp.send_email_smtp(
                    to=recipients,
                    subject=f"eIndkomst: Indkomstoplysninger ({start_month} - {end_month})",
                    html_content="<p>Indkomstoplysninger er vedhæftet som Excel.</p>",
                    files=[str(report_path)],
                )
        logger.info("eIndkomst report sent successfully.")
    except Exception as error:
        raise AirflowFailException("Failed to process eIndkomst report.") from error
    finally:
        with AttachmentUidImapHook(imap_conn_id="eindkomst_imap") as imap:
            # Make sure to delete the processed input email
            imap.delete_email_by_uid(uid=uid, mailbox="INBOX", expunge=True)
        logger.info("Deleted processed eIndkomst input mail from INBOX.")
