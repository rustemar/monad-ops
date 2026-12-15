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
