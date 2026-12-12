"""Browser acceptance check and reproducible PNG capture for a populated demo."""

import os
from pathlib import Path

from playwright.sync_api import sync_playwright


def capture():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel=os.getenv("BROWSER_CHANNEL") or None, headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 920})
        page.goto("http://127.0.0.1:" + os.getenv("UI_PORT", "18501"), timeout=20000)
        page.get_by_text("Five-minute event windows", exact=True).wait_for(
            state="attached", timeout=20000
        )
        for i, name in enumerate(("fleet", "quality", "operations")):
            page.get_by_role("tab").nth(i).click()
            page.locator('[data-testid="stPlotlyChart"]:visible').first.wait_for()
            page.wait_for_timeout(900)
            assert not page.locator('[data-testid="stException"]').count()
            page.screenshot(path=Path("docs/assets") / f"{name}.png")
        browser.close()


if __name__ == "__main__":
    capture()
