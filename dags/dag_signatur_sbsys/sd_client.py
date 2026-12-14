import pendulum
import requests
from airflow.models.connection import Connection
from lxml import etree


class SDClient:
    """Client for SD employment, department, and organization lookups."""

    def __init__(self, connection: Connection) -> None:
        """
        Initialize the HTTPS client with credentials from an Airflow connection.

        :param connection: SD API connection.

        :raises ValueError: If the URL is not HTTPS or credentials are missing.
        """
        self.base_url = (connection.host or "").rstrip("/")
        if not self.base_url.startswith("https://"):
            raise ValueError("SD API URL must use HTTPS")
        if not connection.login or not connection.password:
            raise ValueError("SD API login and password are required")
        self.auth = (connection.login, connection.password)
        self.session = requests.Session()
        self._departments: dict[tuple[str, str], dict | None] = {}
        self._organizations: dict[str, list[dict]] = {}

    def _xml_value(self, element: etree._Element) -> dict | str | None:
        """
        Convert an XML element and its children to nested Python values.

        :param element: XML element to convert.

        :return: Text for a leaf, a dictionary for a parent, or ``None`` for an empty leaf.
        """
        children = list(element)
        if not children:
            return element.text.strip() if element.text and element.text.strip() else None
        result: dict = {}
        for child in children:
            name = etree.QName(child).localname
            value = self._xml_value(child)
            if name in result:
                if not isinstance(result[name], list):
                    result[name] = [result[name]]
                result[name].append(value)
            else:
                result[name] = value
        return result

    def _request(self, method: str, path: str, params: dict[str, str]) -> dict:
        """
        Send an internal SD API request and parse its JSON or XML response.

        :param method: HTTP method.
        :param path: API endpoint relative to the configured base URL.
        :param params: Query parameters for the request.

        :return: Response data as a dictionary.

        :raises ValueError: If an XML response contains a DTD.
        """
        response = self.session.request(
            method, f"{self.base_url}/{path}", params=params,
            auth=self.auth, headers={"Content-Type": "application/xml"}, timeout=60,
        )
        response.raise_for_status()
        if "json" in response.headers.get("Content-Type", ""):
            return response.json()
        root = etree.fromstring(
            response.content, parser=etree.XMLParser(resolve_entities=False, no_network=True)
        )
        if root.getroottree().docinfo.doctype:
            raise ValueError("SD XML response must not contain a DTD")
        if root.xpath("descendant-or-self::*[local-name()='Fault']"):
            raise ValueError("SD API returned a fault")
        return {etree.QName(root).localname: self._xml_value(root)}

    def employment(self, cpr: str, employment_id: str, institution: str) -> dict | None:
        """
        Look up an SD employment by person, employment, and institution.

        :param cpr: CPR number of the person.
        :param employment_id: Employment identifier.
        :param institution: Institution identifier.

        :return: The employment data, or ``None`` if not found.
        """
        response = self._request("GET", "GetEmployment20111201", {
            "InstitutionIdentifier": institution,
            "EmploymentStatusIndicator": "true",
            "PersonCivilRegistrationIdentifier": cpr.replace("-", ""),
            "EmploymentIdentifier": employment_id,
            "DepartmentIdentifier": "",
            "ProfessionIndicator": "false",
            "DepartmentIndicator": "true",
            "WorkingTimeIndicator": "false",
            "SalaryCodeGroupIndicator": "false",
            "SalaryAgreementIndicator": "false",
            "StatusActiveIndicator": "true",
            "StatusPassiveIndicator": "true",
            "submit": "OK",
            "EffectiveDate": "01.01.5000",
        })
        people = (response.get("GetEmployment20111201") or {}).get("Person") or []
        if isinstance(people, dict):
            people = [people]
        for person in people:
            employment = person.get("Employment")
            if employment:
                return employment[0] if isinstance(employment, list) else employment
        return None

    def department(self, institution: str, code: str) -> dict | None:
        """
        Look up an active department by its identifier.

        :param institution: Institution identifier.
        :param code: Department identifier.

        :return: The department data, or ``None`` if not found.

        :raises ValueError: If SD returns multiple departments with the same identifier.
        """
        key = (institution, code)
        if key in self._departments:
            return self._departments[key]
        today = pendulum.now("Europe/Copenhagen").strftime("%d.%m.%Y")
        departments = (self._request("POST", "GetDepartment20080201", {
            "InstitutionIdentifier": institution,
            "DepartmentIdentifier": code,
            "ActivationDate": today,
            "DeactivationDate": today,
            "DepartmentNameIndicator": "true",
        }).get("GetDepartment20080201") or {}).get("Department") or []
        if isinstance(departments, dict):
            departments = [departments]
        matches = [item for item in departments if item.get("DepartmentIdentifier") == code]
        if len(matches) > 1:
            raise ValueError("SD returned multiple departments for an identifier")
        result = matches[0] if matches else None
        self._departments[key] = result
        return result

    def organization(self, institution: str) -> list[dict]:
        """
        Fetch and cache the organization tree for an institution.

        :param institution: Institution identifier.

        :return: Organization entries, or an empty list if none are returned.
        """
        cached = self._organizations.get(institution)
        if cached:
            return cached
        region = ((self._request("GET", "GetOrganization", {
            "RegionCode": "9R",
            "InstitutionCode": institution,
        }).get("OrganizationInformation") or {}).get("Region") or {})
        institutions = region.get("Institution") or []
        result = [institutions] if isinstance(institutions, dict) else institutions
        if result:
            self._organizations[institution] = result
        return result
