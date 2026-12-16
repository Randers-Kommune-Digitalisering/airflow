import logging

from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.providers.http.hooks.http import HttpHook

from dag_virkdk_pnumber_import.virkdk_pnumber_import_data import fetch_pnumbers

logger = logging.getLogger(__name__)

PNUMBERS_VARIABLE = "virkdk_pnumbers"
VIRKDK_HTTP_CONN_ID = "virkdk_api"


def process_virkdk_pnumber_import() -> None:
    """Fetch P-numbers and save them as a JSON Airflow Variable.

    Configure Airflow HTTP connection ``virkdk_api`` with Virk.dk's base URL
    and the API basic-auth credentials.
    """

    logger.info("Starting Virk.dk P-number import process")

    http_hook = HttpHook(method="POST", http_conn_id=VIRKDK_HTTP_CONN_ID)

    logger.info("Created HTTP hook for Virk.dk API")

    pnumbers = fetch_pnumbers(http_hook=http_hook)

    logger.info("got here")

    if not pnumbers:
        raise AirflowFailException(
            "The Virk.dk API returned no P-numbers; keeping the existing "
            "Airflow Variable."
        )

    Variable.set(PNUMBERS_VARIABLE, pnumbers, serialize_json=True)
    logger.info(
        "Saved %s P-numbers to Airflow Variable %s",
        len(pnumbers),
        PNUMBERS_VARIABLE,
    )
