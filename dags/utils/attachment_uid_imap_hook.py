import re
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.providers.imap.hooks.imap import ImapHook


class AttachmentUidImapHook(ImapHook):
    """
    Extend ImapHook to track the UID of a mail with a matching attachment.

    The UID can be used to delete that mail after processing its attachment.
    """

    matched_uid: bytes | None = None

    def _fetch_mail_body(self, mail_id: str) -> str:
        """
        Remember the mail ID while fetching its body through ImapHook.

        :param mail_id: IMAP sequence number of the mail being fetched.
        :return: Decoded mail body.
        """
        self._current_mail_id = mail_id
        return super()._fetch_mail_body(mail_id)

    def _check_mail_body(
        self, response_mail_body: str, name: str, check_regex: bool, latest_only: bool
    ) -> list[tuple[Any, Any]]:
        """
        Find matching attachments and record the containing mail's UID.

        :param response_mail_body: Decoded mail body to inspect.
        :param name: Attachment filename or pattern to match.
        :param check_regex: Treat the name as a regular expression if true.
        :param latest_only: Return only the first matching attachment if true.
        :return: Matching attachment names and payloads.
        :raises AirflowFailException: If the matching mail's UID cannot be retrieved.
        """
        attachments = super()._check_mail_body(response_mail_body, name, check_regex, latest_only)
        if attachments:
            if self.mail_client is None:
                raise AirflowFailException("IMAP connection is not open.")
            status, data = self.mail_client.fetch(self._current_mail_id, "(UID)")
            uid_match = (
                re.search(rb"\bUID (\d+)\b", data[0])
                if status == "OK" and data and isinstance(data[0], bytes)
                else None
            )
            if uid_match is None:
                raise AirflowFailException("Could not identify the mail with the matching attachment.")
            self.matched_uid = uid_match.group(1)
        return attachments

    def delete_email_by_uid(
        self, uid: bytes, mailbox: str = "INBOX", expunge: bool = True
    ) -> None:
        """
        Mark a mail for deletion and optionally expunge the mailbox.

        :param uid: UID of the mail to mark for deletion.
        :param mailbox: Mailbox containing the mail.
        :param expunge: Permanently remove mails marked for deletion if true.
        :raises AirflowFailException: If the mailbox cannot be selected or deletion fails.
        """
        if self.mail_client is None:
            raise AirflowFailException("IMAP connection is not open.")
        status, _ = self.mail_client.select(mailbox)
        if status != "OK":
            raise AirflowFailException(f"Could not select IMAP mailbox {mailbox!r} for deletion.")
        status, _ = self.mail_client.uid("STORE", uid, "+FLAGS", r"(\Deleted)")
        if status != "OK":
            raise AirflowFailException("Could not mark the mail for deletion.")
        if expunge:
            status, _ = self.mail_client.expunge()
            if status != "OK":
                raise AirflowFailException("Could not expunge the IMAP mailbox.")