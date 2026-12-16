"""Visitor navigation between the dashboard and its detail links."""

from urllib.parse import urlsplit

import pytest
from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.config import Config, NodeConfig
from monad_ops.state import State

BASE = "http://dashboard.test/?range=3600&ref=history"


@pytest.fixture
def dashboard(browser):
    client = TestClient(build_app(State(), Config(node=NodeConfig(name="fixture")),
                                  enricher=None, labels=None))

    def serve(route):
        path = urlsplit(route.request.url).path
        if path == "/api/version":
            route.fulfill(json={"enabled": True, "status": "up_to_date", "installed": "1.2.3"})
        elif path == "/api/validator_set":
            route.fulfill(json={"enabled": True, "status": "ok", "epoch": 123,
                                "consensus_count": 190, "execution_count": 202, "bench_count": 12})
        elif path.startswith("/api/"):
            route.fulfill(status=404, body="Unavailable")
        else:
            response = client.get(path)
            route.fulfill(status=response.status_code, body=response.content,
                          content_type=response.headers["content-type"])

    with browser.new_context(reduced_motion="reduce") as context:
        context.route("**/*", serve)
        yield context.new_page()


@pytest.mark.parametrize(("tile", "query", "value"), [
    ("version", "version=node", "1.2.3"),
    ("validator-set", "validator-set=set", "190 / 200"),
])
def test_tile_link_round_trip(dashboard, tile, query, value):
    from playwright.sync_api import expect

    page = dashboard
    base = BASE + "#charts"
    link = f"{BASE}&{query}#charts"
    popup = page.locator("#detail-popup")
    page.goto(base)
    page.locator(f"#{tile}-row").click()
    expect(popup).to_contain_text(value)
    assert page.url == link
    page.locator("#popup-close").click()
    expect(popup).to_be_hidden()
    assert page.url == base

    page.go_back()
    expect(popup).to_be_visible()
    expect(popup).to_contain_text(value)
    assert page.url == link
    page.go_forward()
    expect(popup).to_be_hidden()
    assert page.url == base

    page.goto(link)
    expect(popup).to_contain_text(value)
    page.reload()
    expect(popup).to_be_visible()
    expect(popup).to_contain_text(value)
    page.keyboard.press("Escape")
    assert page.url == base


def test_mixed_and_invalid_popup_links(dashboard):
    from playwright.sync_api import expect

    page = dashboard
    popup = page.locator("#detail-popup")
    page.goto(BASE + "&version=node&validator-set=set")
    expect(popup).to_contain_text("190 / 200")
    page.keyboard.press("Escape")
    assert page.url == BASE

    page.goto(BASE + "&version=other&validator-set=other")
    expect(popup).to_be_hidden()
    page.locator("#version-row").click()
    assert page.url == BASE + "&version=node"
    page.goto(BASE + "&version=node&block=42")
    expect(popup).to_contain_text("block #42 not in retention window")
    page.keyboard.press("Escape")
    assert page.url == BASE


def test_late_version_response_does_not_replace_validator_set(dashboard):
    from playwright.sync_api import expect

    page = dashboard
    held = []
    page.route("**/api/version", lambda route: held.append(route))
    with page.expect_request("**/api/version"):
        page.goto(BASE + "&version=node")
    page.keyboard.press("Escape")
    page.locator("#validator-set-row").click()
    popup = page.locator("#detail-popup")
    expect(popup).to_contain_text("190 / 200")
    assert len(held) == 1
    held[0].fulfill(json={"enabled": True, "status": "up_to_date", "installed": "2.0.0"})
    expect(page.locator("#version-line")).to_have_text("2.0.0")
    expect(popup).to_contain_text("190 / 200")


def test_validator_timing_tracks_epoch_changes_and_recovers(dashboard):
    from playwright.sync_api import expect

    page = dashboard
    page.set_viewport_size({"width": 320, "height": 800})
    snapshot = {
        "enabled": True, "status": "ok", "epoch": 17, "finalized_block": 12345,
        "checked_at": 1700000000, "in_epoch_delay": False,
        "operator": {"id": "42", "active": True, "weight_wei": "1000000000000000000"},
    }
    epoch = {"number": 17, "blocks_in": 25000, "typical_length": 50000, "eta_sec": 7420}
    state = {"epoch": epoch, "last_block_age_sec": 1}
    online = True

    def serve_state(route):
        if online:
            route.fulfill(json=state)
        else:
            route.fulfill(status=503, body="Unavailable")

    page.route("**/api/state", serve_state)
    page.route("**/api/validator_set", lambda route: route.fulfill(json=snapshot))
    page.goto(BASE + "&validator-set=set")
    popup = page.locator("#detail-popup")
    note = page.locator("#popup-epoch-timing")
    expect(popup).to_contain_text("Validator #42 · Active")
    expect(popup).to_contain_text("Finalized block 12,345")
    expect(popup).to_contain_text("Checked")
    expect(note).to_contain_text("~2h 3m")
    expect(popup).not_to_contain_text("5.5h")
    assert note.evaluate("e => e.scrollWidth <= e.clientWidth")

    epoch.update(number=18, blocks_in=1, eta_sec=14999)
    page.evaluate("fetchState()")
    expect(note).to_contain_text("Epoch 18")
    expect(note).to_contain_text("snapshot")
    expect(note).not_to_contain_text("~")
    expect(popup).to_contain_text("Epoch 17 · Finalized block 12,345")
    snapshot.update(epoch=18, finalized_block=35212, in_epoch_delay=True)
    page.evaluate("fetchValidatorSet()")
    expect(note).to_contain_text("Handover")
    expect(note).not_to_contain_text("~")

    snapshot["in_epoch_delay"] = False
    page.evaluate("fetchValidatorSet()")
    expect(note).to_contain_text("~4h 9m")
    online = False
    page.evaluate("fetchState()")
    expect(note).to_contain_text("unavailable")
    expect(note).not_to_contain_text("~")
    expect(popup).to_contain_text("Finalized block 35,212")
    online = True
    page.evaluate("fetchState()")
    expect(note).to_contain_text("~4h 9m")

    for age in (3, None):
        state["last_block_age_sec"] = age
        page.evaluate("fetchState()")
        expect(note).to_contain_text("unavailable")
        expect(page.locator("#k-epoch-sub")).not_to_contain_text("to next epoch")
    state["last_block_age_sec"] = 1
    page.evaluate("fetchState()")
    expect(page.locator("#k-epoch-sub")).to_contain_text("~4h 9m to next epoch")

    for bad in ({"number": 17}, {"eta_sec": None}, {"eta_sec": -60},
                {"typical_length": None}, {"blocks_in": 50001}):
        state["epoch"] = epoch | bad
        page.evaluate("fetchState()")
        expect(note).not_to_contain_text("~")
    state["epoch"] = epoch
    page.evaluate("fetchState()")
    expect(note).to_contain_text("~4h 9m")
    page.route("**/api/validator_set", lambda route: route.fulfill(status=503))
    page.evaluate("fetchValidatorSet()")
    expect(popup).to_contain_text("Membership unknown")
    expect(popup).not_to_contain_text("~4h 9m")
