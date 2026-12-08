from enum import IntEnum
from typing import Protocol
from uuid import UUID

from sqlalchemy import Enum, MetaData, Table
from sqlalchemy.engine import Engine
from sqlalchemy.orm import declarative_base


class StatusCode(IntEnum):
    """
    Upload statuses stored by name in the externally maintained database.
    """

    FAILED = 0
    FAILED_TRY_AGAIN = 1
    RECEIVED = 2
    PROCESSING = 3
    SUCCESS = 4


class SignaturUpload(Protocol):
    """
    Fields required from a reflected Signatur upload record.
    """

    id: UUID
    cpr: str
    employment: str
    institutionIdentifier: str
    file_data: bytes
    file_name: str
    file_mimetype: str


def reflect_signatur_fileupload(engine: Engine) -> type:
    """
    Map the externally maintained upload table without creating its schema.

    :param engine: Database engine used to reflect the table.
    
    :return: ORM class with ``status`` mapped to :class:`StatusCode`.
    """
    table = Table("signatur_fileupload", MetaData(), autoload_with=engine)
    reflected_type = table.c.status.type
    table.c.status.type = Enum(
        StatusCode,
        name=getattr(reflected_type, "name", None),
        schema=getattr(reflected_type, "schema", None),
    )
    base = declarative_base()

    class SignaturFileupload(base):
        """ORM mapping for the reflected upload table."""
        __table__ = table

    return SignaturFileupload
