"""Optional browser test. Install Playwright and Chromium first."""
import tempfile
from pathlib import Path
from threading import Thread

from playwright.sync_api import sync_playwright, expect
from server import create_server

with tempfile.TemporaryDirectory() as tmp, create_server(Path(tmp)/'ui.sqlite', 0) as server:
    Thread(target=server.serve_forever, daemon=True).start()
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch()
            page = browser.new_page()
            page.goto(f'http://127.0.0.1:{server.server_port}')
            expect(page.locator('#status')).to_contain_text('reconciled')
            page.get_by_role('button', name='Transfer', exact=True).click()
            expect(page.locator('#accounts')).to_contain_text('9,875.00')
            page.get_by_text('Replay last request').click()
            expect(page.locator('#note')).to_contain_text('no additional posting')
            expect(page.locator('#title')).to_contain_text('1 posted')
            page.get_by_text('Reverse', exact=True).click()
            expect(page.locator('#title')).to_contain_text('2 posted')
            expect(page.locator('#accounts')).to_contain_text('10,000.00')
            page.set_viewport_size({'width': 375, 'height': 800})
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            browser.close()
    finally:
        server.shutdown()
