import logging
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.providers.http.hooks.http import HttpHook

logger = logging.getLogger(__name__)

VIRK_PRODUCTION_UNITS_ENDPOINT = "/cvr-permanent/produktionsenhed/_search"
VIRK_SEARCH_PAGE_SIZE = 1000


def _extract_hits(response_data: Any) -> list[dict[str, Any]]:
    if not isinstance(response_data, dict):
        raise AirflowFailException("Virk.dk returned a non-object JSON response.")

    hits_container = response_data.get("hits")
    if (
        not isinstance(hits_container, dict)
        or not isinstance(hits_container.get("hits"), list)
    ):
        raise AirflowFailException("Virk.dk response is missing the hits.hits list.")

    hits = hits_container["hits"]
    if any(not isinstance(hit, dict) for hit in hits):
        raise AirflowFailException("Virk.dk response contains an invalid search hit.")

    return hits


def _extract_pnumber(hit: dict[str, Any]) -> str:
    source = hit.get("_source")
    production_unit = (
        source.get("VrproduktionsEnhed") if isinstance(source, dict) else None
    )
    pnumber = (
        production_unit.get("pNummer")
        if isinstance(production_unit, dict)
        else None
    )

    if isinstance(pnumber, bool) or not isinstance(pnumber, (int, str)):
        raise AirflowFailException(
            "Virk.dk response contains a production unit without a valid P-number."
        )

    pnumber_string = str(pnumber)
    if not pnumber_string.isascii() or not pnumber_string.isdigit():
        raise AirflowFailException(
            "Virk.dk response contains a non-numeric P-number."
        )

    return pnumber_string


def fetch_pnumbers(
    http_hook: HttpHook,
    page_size: int = VIRK_SEARCH_PAGE_SIZE,
) -> list[str]:
    """Fetch all production-unit P-numbers using search-after pagination."""

    pnumbers: set[str] = set()

    payload: dict[str, Any] = {
        "size": page_size,
        "query": {
            "term": {
                "VrproduktionsEnhed.produktionsEnhedMetadata.nyesteCvrNummerRelation": 29189668,
            },
        },
        "sort": [{"VrproduktionsEnhed.pNummer": "asc"}],
    }

    response = http_hook.run(
        endpoint=VIRK_PRODUCTION_UNITS_ENDPOINT,
        json=payload,
        headers={"Content-Type": "application/json"},
        extra_options={"timeout": 30},
    )

    logger.info("response:")
    logger.info(response.text)

    hits = _extract_hits(response.json())
    pnumbers.update(_extract_pnumber(hit) for hit in hits)

    result = sorted(pnumbers)
    logger.info(
        "Fetched %s unique P-numbers from Virk.dk",
        len(result),
    )
    return result

