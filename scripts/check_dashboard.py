"""Browser acceptance check for the local demo. Requires Playwright and Chrome."""

from pathlib import Path

from playwright.sync_api import expect, sync_playwright

with sync_playwright() as pw:
    browser = pw.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1440, "height": 1120})
    page.set_default_timeout(60000)
    page.goto("http://127.0.0.1:8501/")
    expect(page.get_by_text("Units completed", exact=True).first).to_be_visible(timeout=90000)
    charts = page.locator(".js-plotly-plot")
    expect(charts).to_have_count(3, timeout=30000)
    expect(page.locator(".js-plotly-plot .barlayer").first).to_be_visible(timeout=30000)
    page.screenshot(path="docs/dashboard.png")
    with page.expect_download() as download:
        page.get_by_text("Download CSV", exact=True).click()
    assert len(Path(download.value.path()).read_text().splitlines()) == 3601
    for name in [
        "Production analytics",
        "Machine performance",
        "Quality control",
        "Order tracking",
        "Data quality",
        "Pipeline monitoring",
    ]:
        page.get_by_text(name, exact=True).first.click()
        expect(page.get_by_role("heading", name=name)).to_be_visible(timeout=30000)
        expect(page.locator('[data-testid="stException"]')).to_have_count(0)
    page.get_by_text("Databricks snapshot", exact=True).first.click()
    expect(page.get_by_text("Mean duration (seconds)", exact=True).first).to_be_visible(
        timeout=30000
    )
    # Keep execution IDs out of the public chart screenshot.
    page.locator(".js-plotly-plot").first.screenshot(path="docs/workflow.png")
    page.get_by_text("Executive overview", exact=True).first.click()
    expect(page.get_by_text("44", exact=True).first).to_be_visible(timeout=30000)
    browser.close()
    print("Dashboard browser checks passed")
