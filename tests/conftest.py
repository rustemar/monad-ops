from pathlib import Path
from shutil import which

import pytest


@pytest.fixture(scope="module")
def browser():
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as pw:
        exe = which("google-chrome") or pw.chromium.executable_path
        if not Path(exe).is_file():
            pytest.skip("Chromium is required for the visitor test")
        with pw.chromium.launch(executable_path=exe) as instance:
            yield instance
