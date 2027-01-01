"""Optional offline browser check against the isolated preview dist directory."""

import sys
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from playwright.sync_api import expect, sync_playwright


def check(dist, executable=None):
    with (
        ThreadingHTTPServer(
            ("127.0.0.1", 0), partial(SimpleHTTPRequestHandler, directory=dist)
        ) as server,
        sync_playwright() as pw,
    ):
        Thread(target=server.serve_forever, daemon=True).start()
        browser = pw.chromium.launch(executable_path=executable)
        page = browser.new_page()
        root = f"http://127.0.0.1:{server.server_port}/"
        page.route(
            "**/*",
            lambda route: (
                route.continue_()
                if route.request.url.startswith(root)
                else route.abort()
            ),
        )
        page.goto(root)
        expect(page.locator("#root")).not_to_be_empty()
        page.get_by_role("link", name="Post-trade demo").click()
        expect(page.locator(".pt-stats")).to_contain_text("£490.25")
        page.get_by_text("Original solar and wind comparison").click()
        expect(page.frame_locator("iframe").locator("#chart")).to_be_visible()
        page.get_by_role("button", name="gas").click()
        expect(page.locator(".pt-stats")).to_contain_text("£406.00")
        expect(page.locator("main")).not_to_contain_text("solar")
        page.set_viewport_size({"width": 390, "height": 844})
        page.get_by_role("button", name="power").click()
        expect(page.locator(".pt-stats")).to_contain_text("£84.25")
        expect(page.locator("main")).to_contain_text("missing UTI")
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        page.route(
            "**/manifest.json",
            lambda route: route.fulfill(json={"status": "incomplete"}),
        )
        page.reload()
        expect(page.get_by_role("alert")).to_contain_text("withheld")
        expect(page.locator(".pt-stats")).to_have_count(0)
        browser.close()
        server.shutdown()
        print("Dashboard smoke passed")


if __name__ == "__main__":
    check(*sys.argv[1:])
