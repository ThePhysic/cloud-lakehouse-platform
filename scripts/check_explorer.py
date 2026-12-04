"""Exercise the real Pages bundle anonymously in desktop and mobile Chromium."""

import argparse
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urljoin

from playwright.sync_api import expect, sync_playwright


@contextmanager
def preview(root):
    handler = partial(SimpleHTTPRequestHandler, directory=root)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/"
        finally:
            server.shutdown()
            worker.join()


def smoke(browser, url, width):
    page = browser.new_page(viewport={"width": width, "height": 900})
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("requestfailed", lambda request: errors.append(request.url))
    page.on(
        "response", lambda response: errors.append(response.url) if response.status >= 400 else None
    )

    try:
        assert page.goto(url).ok
        expect(page.get_by_text("Variance that blocked publication")).to_be_visible()
        expect(page.locator("#decision-output")).to_contain_text("51,285")
        page.locator("#decision").select_option("restored")
        expect(page.locator("#decision-output")).to_contain_text("12 products")
        page.locator("#decision").select_option("parity")
        expect(page.locator("#decision-output")).to_contain_text("100 invoice balances")
        page.get_by_role("link", name="Lineage", exact=True).click()
        assert page.url.endswith("#lineage")
        for value, text in [
            ("source", "28194576"),
            ("kafka", "p7.events:0:489"),
            ("delta", "Silver history version"),
            ("api", "Separate portable API release"),
        ]:
            page.locator("#stage").select_option(value)
            expect(page.locator("#lineage-output")).to_contain_text(text)
        page.get_by_role("link", name="Operations", exact=True).click()
        expect(page.locator("#operations-output")).to_contain_text("19.234")
        operations = page.get_by_role("link", name="Open the captured carrier operations dashboard")
        assert page.request.get(urljoin(url, operations.get_attribute("href"))).ok
        page.get_by_text("Membership M0 historical correction").click()
        expect(page.locator("#correction")).to_contain_text("$169.00")
        page.get_by_text("Governed API results and ML evaluation").click()
        expect(page.locator("#governance")).to_contain_text("HTTP 403")
        expect(page.locator("#governance")).to_contain_text("0.2553")
        for picture in page.locator("figure img").all():
            picture.scroll_into_view_if_needed()
            expect(picture).to_be_visible()
            expect(picture).to_have_js_property("complete", True)
            assert picture.evaluate("(img) => img.naturalWidth") > 0
        for value, text in [
            ("customer_join", "BroadcastHashJoin"),
            ("date_scan", "PartitionFilters"),
            ("formats", "snappy parquet"),
            ("layout", "369,683"),
            ("compaction", "37 route totals"),
        ]:
            page.locator("#benchmark").select_option(value)
            if value in {"customer_join", "date_scan"}:
                page.locator("#benchmark-output summary").last.click()
            expect(page.locator("#benchmark-output")).to_contain_text(text)
        assert page.evaluate("document.documentElement.scrollWidth === window.innerWidth"), width
        for name in ("spark-performance.png", "storage-layout.png", "social-preview.png"):
            asset = page.request.get(urljoin(url, f"assets/{name}"))
            assert asset.ok and asset.body().startswith(b"\x89PNG\r\n\x1a\n"), name
        assert not errors, errors
        print(f"Verified anonymous evidence navigation and assets at {width}px")
    finally:
        page.close()


def check(url, channel):
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel=channel)
        try:
            for width in (1440, 390):
                smoke(browser, url, width)
        finally:
            browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url")
    parser.add_argument("--root", type=Path, default=Path("dist/explorer"))
    parser.add_argument("--channel", help="Installed browser channel, for example msedge")
    args = parser.parse_args()
    if args.url:
        check(args.url.rstrip("/") + "/", args.channel)
    else:
        with preview(args.root) as url:
            check(url, args.channel)
