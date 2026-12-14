import json
import time
from typing import Any

import requests
from airflow.models.connection import Connection


class SbsysClient:
    """SBSYS API client for Signatur personnel cases and journalization."""

    def __init__(self, connection: Connection) -> None:
        self._base_url = connection.host.rstrip("/")
        self._token_url = connection.extra_dejson["token_url"]
        if not self._base_url.startswith("https://") or not self._token_url.startswith("https://"):
            raise ValueError("SBSYS API and token URLs must use HTTPS")
        self._client_id = connection.login
        self._client_secret = connection.password
        self._username = connection.extra_dejson["username"]
        self._password = connection.extra_dejson["password"]
        self._session = requests.Session()
        self._access_token = None
        self._access_token_expiry = 0.0

    def _request(self, method: str, path: str, **kwargs) -> Any:
        if time.monotonic() >= self._access_token_expiry:
            response = self._session.post(
                self._token_url,
                data={
                    "grant_type": "password",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                    "username": self._username,
                    "password": self._password,
                },
                timeout=20,
            )
            response.raise_for_status()
            token = response.json()
            self._access_token = token["access_token"]
            self._access_token_expiry = time.monotonic() + max(0, token["expires_in"] - 30)

        response = self._session.request(
            method,
            f"{self._base_url}/{path}",
            headers={"Authorization": f"Bearer {self._access_token}"},
            timeout=20,
            **kwargs,
        )
        response.raise_for_status()
        return response.json()

    def get_active_signatur_cases(self, cpr: str) -> list[dict]:
        if "-" not in cpr:
            cpr = f"{cpr[:6]}-{cpr[6:]}"
        cases = self._request(
            "POST", "api/sag/search", json={"PrimaerPerson": {"CprNummer": cpr}}
        )["Results"]
        return [
            case for case in cases
            if case.get("SagsStatus", {}).get("Navn") == "Aktiv"
            if case.get("Nummer", "").startswith("81.03.00-G01")
        ]

    def get_delforloeb(self, sag_id: int) -> list[dict]:
        return self._request("GET", f"api/delforloeb/sag/{sag_id}")

    def journalize_signatur(
        self, file: bytes, filename: str, mimetype: str, sag_id: int, delforloeb_id: int
    ) -> dict:
        metadata = {
            "SagID": sag_id,
            "OmfattetAfAktindsigt": True,
            "DokumentNavn": "E-rekruttering - Ansættelsesdata",
            "DokumentArt": {"Id": 1},
        }
        return self._request(
            "POST",
            f"api/dokument/journaliser/{delforloeb_id}",
            files={
                "file": (filename, file, mimetype),
                "json": (None, json.dumps(metadata, ensure_ascii=False), "application/json"),
            },
        )
