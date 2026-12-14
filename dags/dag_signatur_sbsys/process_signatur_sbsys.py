import logging
import time
from datetime import datetime, timedelta, timezone

from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy.orm import Session

from dag_signatur_sbsys.model import SignaturUpload, StatusCode, reflect_signatur_fileupload
from dag_signatur_sbsys.rpa import check_personnel_case
from dag_signatur_sbsys.sbsys_client import SbsysClient
from dag_signatur_sbsys.sd_client import SDClient


logger = logging.getLogger(__name__)


def _department_mapping(sd_client: SDClient, institution_id: str) -> dict[str, set[str]]:
    """
    Group active SD departments by their level-three parent.

    :param sd_client: Client used to fetch the organization tree.
    :param institution_id: Institution identifier.
    :return: Level-three codes mapped to their eligible descendant codes.

    :raises ValueError: If the organization has no level-three departments.
    """
    mapping: dict[str, set[str]] = {}

    def visit(department: dict, level_3_code: str | None = None) -> None:
        """
        Add eligible descendants of a level-three department to the mapping.

        :param department: Department node from the organization tree.
        :param level_3_code: Current level-three department code, if any.
        """
        level = int(department["DepartmentLevel"])
        code = department["DepartmentCode"]
        name = department.get("DepartmentCodeName") or ""
        if level == 3 and not level_3_code:
            level_3_code = code
            mapping[level_3_code] = set()
        elif level_3_code and level < 3 and "UDGÅET" not in name and "IKKE I BRUG" not in name:
            mapping[level_3_code].add(code)
        children = department.get("Department") or []
        if isinstance(children, dict):
            children = [children]
        for child in children:
            visit(department=child, level_3_code=level_3_code)

    for organization in sd_client.organization(institution=institution_id):
        children = organization.get("Department") or []
        if isinstance(children, dict):
            children = [children]
        for child in children:
            visit(department=child)

    if not mapping:
        raise ValueError("No SD level 3 departments found")

    return mapping


def _match_case(sd_client: SDClient, cases: list[dict], department_code: str,
                department: dict, institution_id: str,
                mapping: dict[str, set[str]]) -> dict | None:
    """
    Find a case matching the department or an eligible sibling.

    :param sd_client: Client used to look up sibling departments.
    :param cases: Active SBSYS personnel cases.
    :param department_code: Employment department code.
    :param department: Employment department details.
    :param institution_id: Institution identifier.
    :param mapping: Level-three codes mapped to eligible descendant codes.

    :return: The matching case, or ``None`` if none matches.
    """
    department_names = {department_name} if (department_name := department.get("DepartmentName")) else set()
    siblings = next((codes for codes in mapping.values() if department_code in codes), set())
    for sibling_code in siblings - {department_code}:
        sibling = sd_client.department(institution=institution_id, code=sibling_code)
        sibling_name = (sibling or {}).get("DepartmentName")
        if sibling_name:
            department_names.add(sibling_name)

    named_cases = [
        (case, (case.get("Ansaettelsessted") or {}).get("Navn"))
        for case in cases
        if (case.get("Ansaettelsessted") or {}).get("Navn")
    ]
    exact_matches = [case for case, name in named_cases if name in department_names]
    if exact_matches:
        return exact_matches[0] if len(exact_matches) == 1 else None
    prefix_matches = [
        case for case, name in named_cases
        if any(
            len(department_name) == 30 and name.startswith(department_name)
            for department_name in department_names
        )
    ]
    return prefix_matches[0] if len(prefix_matches) == 1 else None


def _find_sbsys_case(sd_client: SDClient, sbsys_client: SbsysClient, cpr: str,
                     department_code: str, department: dict,
                     institution_id: str, mapping: dict[str, set[str]]) -> tuple[dict | None, str | None]:
    """
    Match active SBSYS cases against the SD department and its level-three group.

    :param sd_client: Client used to look up sibling departments.
    :param sbsys_client: Client used to fetch active SBSYS cases.
    :param cpr: CPR number of the person.
    :param department_code: Employment department code.
    :param department: Employment department details.
    :param institution_id: Institution identifier.
    :param mapping: Level-three codes mapped to eligible descendant codes.

    :return: The matched case and no error, or no case and an error message.
    """
    cases = sbsys_client.get_active_signatur_cases(cpr=cpr)
    if not cases:
        return None, "No active personnel cases found in SBSYS after SD check"

    matched = _match_case(
        sd_client=sd_client, cases=cases, department_code=department_code,
        department=department, institution_id=institution_id, mapping=mapping,
    )
    if matched:
        return matched, None
    return None, f"{len(cases)} active personnel cases found in SBSYS, but none matched the SD employment department"


def _fetch_personalesag(sd_client: SDClient, sbsys_client: SbsysClient, cpr: str,
                        employment_id: str, institution_id: str,
                        personaleweb_credentials: tuple[str, str]) -> tuple[dict | None, str | None]:
    """
    Fetch the active personnel case for a given SD employment.

    Fetch the SD department and organization once, then match SBSYS cases.
    If Personaleweb finds a case, wait 5 seconds and check SBSYS again.
    If still unmatched, wait another 30 seconds for one final check.

    :param sd_client: SD client instance.
    :param sbsys_client: SBSYS client instance.
    :param cpr: CPR number of the person.
    :param employment_id: Employment ID in SD.
    :param institution_id: Institution identifier.
    :param personaleweb_credentials: Login for the Personaleweb browser robot.

    :return: The matched case and no error, or no case and an error message.
    """
    employment = sd_client.employment(cpr=cpr, employment_id=employment_id, institution=institution_id)
    if not employment:
        return None, "SD employment not found"
    code = (employment.get("EmploymentDepartment") or {}).get("DepartmentIdentifier")
    if not code:
        return None, "SD employment has no department identifier"
    department = sd_client.department(institution=institution_id, code=code)
    if not department:
        return None, "SD department lookup returned no department"
    mapping = _department_mapping(sd_client=sd_client, institution_id=institution_id)

    matched, error = _find_sbsys_case(
        sd_client=sd_client, sbsys_client=sbsys_client, cpr=cpr,
        department_code=code, department=department, institution_id=institution_id,
        mapping=mapping,
    )
    if matched:
        return matched, None
    if not check_personnel_case(
        cpr=cpr, employment_id=employment_id,
        username=personaleweb_credentials[0], password=personaleweb_credentials[1],
    ):
        return None, error
    time.sleep(5)
    matched, error = _find_sbsys_case(
        sd_client=sd_client, sbsys_client=sbsys_client, cpr=cpr,
        department_code=code, department=department, institution_id=institution_id,
        mapping=mapping,
    )
    if matched:
        return matched, None
    time.sleep(30)
    return _find_sbsys_case(
        sd_client=sd_client, sbsys_client=sbsys_client, cpr=cpr,
        department_code=code, department=department, institution_id=institution_id,
        mapping=mapping,
    )


def _process_upload(sd_client: SDClient, sbsys_client: SbsysClient, upload_record: SignaturUpload,
                    personaleweb_credentials: tuple[str, str]) -> tuple[StatusCode, str]:
    """
    Process a single Signatur upload and journalize it in SBSYS.

    :param sd_client: Client used to locate the employment department.
    :param sbsys_client: Client used to locate the case and upload the file.
    :param upload_record: Upload record being processed.
    :param personaleweb_credentials: Login for the Personaleweb browser robot.

    :return: The resulting status and message to store on the record.
    """
    case, error = _fetch_personalesag(
        sd_client=sd_client, sbsys_client=sbsys_client, cpr=upload_record.cpr,
        employment_id=upload_record.employment, institution_id=upload_record.institutionIdentifier,
        personaleweb_credentials=personaleweb_credentials,
    )
    if not case:
        logger.warning(msg=f"Upload {upload_record.id}: personnel case lookup failed")
        return StatusCode.FAILED_TRY_AGAIN, error or "Personnel case not found"
    logger.info(msg=f"Upload {upload_record.id}: matched SBSYS case {case.get('Id')}")
    subcases = sbsys_client.get_delforloeb(sag_id=case["Id"])
    if not subcases:
        return StatusCode.FAILED, "No 'delforløb' found for case"
    if len(subcases) != 1:
        return StatusCode.FAILED, "Multiple 'delforløb' found; manual review required"
    response = sbsys_client.journalize_signatur(
        file=upload_record.file_data, filename=upload_record.file_name,
        mimetype=upload_record.file_mimetype, sag_id=case["Id"],
        delforloeb_id=subcases[0]["ID"],
    )
    if not response:
        return StatusCode.FAILED_TRY_AGAIN, "Failed to upload file, try again"
    return StatusCode.SUCCESS, "File was uploaded successfully"


def process_uploads(sd_client: SDClient, sbsys_client: SbsysClient, database_hook: PostgresHook,
                    personaleweb_credentials: tuple[str, str]) -> None:
    """
    Process pending uploads and fail the DAG after any unexpected processing errors.

    :param sd_client: Client used to look up SD employments and departments.
    :param sbsys_client: Client used for SBSYS cases and journalization.
    :param database_hook: Database hook for the Signatur upload table.
    :param personaleweb_credentials: Login for the Personaleweb browser robot.

    :raises RuntimeError: If one or more uploads raised an exception during processing.
    """
    engine = database_hook.get_sqlalchemy_engine()
    UploadModel = reflect_signatur_fileupload(engine=engine)
    with Session(bind=engine, expire_on_commit=False) as session:
        exception_count = 0
        interrupted_count = 0
        while True:
            with session.begin():
                interrupted = (
                    session.query(UploadModel)
                    .filter(
                        UploadModel.status == StatusCode.PROCESSING,
                        UploadModel.updated_at < datetime.now(tz=timezone.utc) - timedelta(minutes=30),
                    )
                    .update(
                        values={
                            UploadModel.status: StatusCode.FAILED,
                            UploadModel.message: "Interrupted; verify SBSYS before retrying",
                            UploadModel.updated_at: datetime.now(tz=timezone.utc),
                        },
                        synchronize_session=False,
                    )
                )
                if interrupted:
                    interrupted_count += interrupted
                    logger.warning(msg=f"Marked {interrupted} stale uploads for manual review")
                pending_record = (
                    session.query(UploadModel)
                    .filter(UploadModel.status == StatusCode.RECEIVED)
                    .order_by(UploadModel.updated_at.asc())
                    .with_for_update(skip_locked=True)
                    .first()
                )
                if pending_record is not None:
                    pending_record.status = StatusCode.PROCESSING
                    pending_record.updated_at = datetime.now(tz=timezone.utc)
                    session.flush()
                    session.refresh(instance=pending_record)
                    session.expunge(instance=pending_record)
                else:
                    pending_record = None
            if pending_record is None:
                logger.info(msg="No more Signatur uploads to process")
                if exception_count or interrupted_count:
                    raise RuntimeError(
                        f"{exception_count} Signatur uploads failed with exceptions; "
                        f"{interrupted_count} interrupted uploads require manual review"
                    )
                return

            logger.info(msg=f"Picked up upload {pending_record.id}")
            try:
                status, message = _process_upload(
                    sd_client=sd_client, sbsys_client=sbsys_client, upload_record=pending_record,
                    personaleweb_credentials=personaleweb_credentials,
                )
            except Exception as exc:
                logger.error(msg=f"Upload {pending_record.id}: processing failed ({type(exc).__name__})")
                exception_count += 1
                status, message = StatusCode.FAILED, "Processing failed unexpectedly!"
            with session.begin():
                session.add(instance=pending_record)
                pending_record.status = status
                pending_record.message = message
                pending_record.updated_at = datetime.now(tz=timezone.utc)
            logger.info(msg=f"Upload {pending_record.id}: committed status {status}")
