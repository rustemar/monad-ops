"""Optional Chromium contract test for the dashboard's staking consumers."""

from pathlib import Path
from shutil import which
from urllib.parse import urlsplit

import pytest
from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.config import Config, NodeConfig, OperatorConfig
from monad_ops.state import State


@pytest.fixture(scope="module")
def browser():
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as pw:
        exe = which("google-chrome") or pw.chromium.executable_path
        if not Path(exe).is_file():
            pytest.skip("Chromium is required for the visitor test")
        with pw.chromium.launch(executable_path=exe) as instance:
            yield instance


@pytest.mark.parametrize(("width", "chain", "unit"), [
    (320, "testnet", "test MON"), (390, "testnet", "test MON"),
    (1440, "testnet", "test MON"), (1440, "mainnet", "MON"),
])
def test_operator_card_detail_and_profile(browser, width, chain, unit):
    cfg = Config(node=NodeConfig(name="fixture"),
                 operator=OperatorConfig(handle="example", chain=chain))
    operator = {"id": "18446744073709551615", "active": True, "weight_wei": str(10**25 + 1)}
    cfg.validator_set.validator_id = int(operator["id"])
    client = TestClient(build_app(State(), cfg, enricher=None, labels=None))
    snapshot = {
        "enabled": True, "status": "ok", "epoch": 17, "finalized_block": 12345,
        "consensus_count": 195, "execution_count": 203, "bench_count": 8,
        "in_epoch_delay": False, "operator": operator,
    }
    available = False

    def serve(route):
        path = urlsplit(route.request.url).path
        if path == "/api/validator_set":
            if available:
                route.fulfill(json=snapshot)
            else:
                route.fulfill(status=503, body="Unavailable")
        elif path.startswith("/api/"):
            route.fulfill(status=503, body="Unused fixture endpoint")
        else:
            response = client.get(path)
            route.fulfill(status=response.status_code, body=response.content,
                          content_type=response.headers["content-type"])

    with browser.new_context(viewport={"width": width, "height": 844}) as ctx:
        ctx.route("**/*", serve)
        page = ctx.new_page()
        page.goto("http://dashboard.test/")
        tile = page.locator("#validator-set-operator")
        page.locator("#validator-set-row").click()
        detail = page.locator("#popup-validator-operator")
        profile = ctx.new_page()
        profile.goto("http://dashboard.test/profile/example")
        cell = profile.locator("#prof-validator-operator")
        boxes = (tile, detail, cell)

        def refresh():
            page.evaluate("fetchValidatorSet()")
            profile.evaluate("profileLoad()")

        def check(membership, weight, source):
            expected_title = f"Validator #{operator['id']} · {membership}"
            for box in boxes:
                assert box.locator("strong").inner_text() == expected_title
                assert box.locator("div").inner_text() == weight
                assert box.locator("small").inner_text() == source
                assert box.evaluate("e => e.scrollWidth <= e.clientWidth")
            assert all(p.evaluate("document.documentElement.scrollWidth <= innerWidth")
                       for p in (page, profile))

        unknown_source = "Epoch unknown · Finalized block unknown"
        check("Membership unknown", "Voting weight unknown", unknown_source)
        available = True
        refresh()
        source = "Epoch 17 · Finalized block 12,345"
        check("Active", f"Voting weight 10,000,000.000000000000000001 {unit}", source)
        operator.update(active=False, weight_wei="0")
        snapshot["in_epoch_delay"] = True
        refresh()
        check("Not active", f"Voting weight 0 {unit}", source + " · Handover")
        operator.update(active=True, weight_wei=None)
        snapshot["in_epoch_delay"] = False
        refresh()
        check("Membership unknown", "Voting weight unknown", source)
        operator.update(active=False, weight_wei="1")
        refresh()
        check("Membership unknown", "Voting weight unknown", source)
        snapshot["status"] = "unknown"
        operator.update(active=None, weight_wei=None)
        refresh()
        check("Membership unknown", "Voting weight unknown", source)
        snapshot["status"] = "ok"
        operator.update(active=True, weight_wei="1")
        refresh()
        snapshot["finalized_block"] = None
        refresh()
        check("Membership unknown", "Voting weight unknown", "Epoch 17 · Finalized block unknown")
        snapshot["finalized_block"] = 12345
        refresh()
        check("Active", f"Voting weight 0.000000000000000001 {unit}", source)
        available = False
        refresh()
        check("Membership unknown", "Voting weight unknown", unknown_source)
        available = True
        snapshot["operator"] = None
        refresh()
        assert all(box.is_hidden() for box in boxes)
        assert page.locator("#validator-set-status").inner_text() == "195/200"
        assert profile.locator("#prof-valset").inner_text() == "195 / 200"
        available = False
        refresh()
        assert all(box.is_hidden() for box in boxes)
