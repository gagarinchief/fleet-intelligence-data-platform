"""Capture the provisioned dashboard only after real series have arrived."""

import os
from pathlib import Path

from playwright.sync_api import sync_playwright

from scripts.fleet import init


def capture():
    init()
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel=os.getenv("BROWSER_CHANNEL") or None, headless=True)
        page = browser.new_page(viewport={"width": 1500, "height": 1200})
        base = "http://127.0.0.1:" + os.environ.get("GRAFANA_PORT", "13000")
        assert page.request.post(
            base + "/login", data={"user": "admin", "password": os.environ["GRAFANA_PASSWORD"]}
        ).ok
        page.goto(base + "/d/fleet-health/fleet?from=now-10m&to=now&kiosk&theme=dark")
        page.get_by_text("Validation pass rate", exact=True).first.wait_for(timeout=25000)
        page.locator("canvas").first.wait_for(state="visible")
        page.wait_for_timeout(4000)
        if "No data" in page.locator("body").inner_text():
            raise ValueError("Check Prometheus targets and complete the incident demo first")
        page.screenshot(path=Path("docs/assets/grafana.png"))
        browser.close()


if __name__ == "__main__":
    capture()
