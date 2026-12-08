import logging

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError, sync_playwright


logger = logging.getLogger(__name__)


def check_personnel_case(cpr: str, employment_id: str, username: str, password: str) -> bool:
    """
    Check for a personnel case in SD Personaleweb.

    :param cpr: CPR number of the person.
    :param employment_id: Employment identifier.
    :param username: Personaleweb username.
    :param password: Personaleweb password.

    :return: Whether a personnel case was found without a page error.
    """
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        try:
            page = browser.new_page()
            page.set_default_timeout(30000)
            page.goto("https://sd.dk/start", wait_until="networkidle")
            page.locator("#arbejdspladsButton").click()
            iframe = page.locator("iframe").element_handle()
            frame = iframe.content_frame() if iframe else None
            if frame is None:
                raise RuntimeError("SD login frame is unavailable")
            value = frame.locator("#oiosaml-idp").evaluate(
                """select => [...select.options]
                    .find(option => option.textContent.trim() === 'Randers Kommune')?.value"""
            )
            if not value:
                raise RuntimeError("SD municipality is unavailable")
            page.goto(f"https://sd.dk/{value}")
            page.locator("#userNameInput").fill(username)
            page.locator("#passwordInput").fill(password)
            page.locator("#submitButton").click()
            page.get_by_text("Personaleweb", exact=True).first.wait_for(timeout=45000)
            page.goto("https://www.silkeborgdata.dk/sdpw/", wait_until="networkidle")

            tags = page.locator("#tags")
            tags.fill("")
            tags.press_sequentially(f'{cpr.replace("-", "")} {employment_id}', delay=100)
            try:
                page.locator(".ui-menu-item").first.wait_for(timeout=5000)
            except PlaywrightTimeoutError:
                return False
            page.locator(".ui-menu-item").first.click()
            page.goto(
                "https://www.silkeborgdata.dk/sdpw/faces/esdh/psag/PersonalesagLoader.xhtml?from=frontpage",
                wait_until="networkidle",
            )
            page.locator("#sager").wait_for()
            state = page.evaluate(
                """() => ({
                    found: [...document.querySelectorAll("[id^='psagform']")]
                        .some(el => el.textContent.trim() === 'Personalesag'),
                    error: !!document.querySelector('.ui-messages-error, .ui-message-error')
                        || /der opstod en fejl|adgang nægtet|ingen adgang|unexpected error/i
                            .test(document.body.innerText)
                })"""
            )
            logger.info(f"SD RPA personnel case found={state['found']}, page_error={state['error']}")
            return bool(state["found"] and not state["error"])
        finally:
            browser.close()
