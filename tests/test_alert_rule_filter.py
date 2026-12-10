"""Filter the persisted history through its API and its visitor controls."""

import time
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.config import Config, NodeConfig
from monad_ops.rules.events import AlertEvent, Severity
from monad_ops.state import State
from monad_ops.storage import Storage


@pytest.fixture
def history(tmp_path):
    storage = Storage(tmp_path / "alerts.db")
    now = int(time.time())
    for age, rule, severity, title in (
        (90000, "network_layer_signal", Severity.RECOVERED, "Earlier recovery"),
        (60, "network_layer_signal", Severity.RECOVERED, "WireAuth recovered"),
        (40, "network_layer_signal", Severity.WARN, "WireAuth warning"),
        (30, "probe:disk_usage", Severity.WARN, "Disk warning"),
        (10, "probe:stale_deploy", Severity.WARN, "Legacy dashboard restart"),
    ):
        storage.write_alert(AlertEvent(
            rule=rule, severity=severity, key=rule, title=title, detail="",
        ), ts=now - age)
    app = build_app(State(storage=storage), Config(node=NodeConfig(name="fixture")),
                    enricher=None, labels=None)
    with TestClient(app) as client:
        yield client
    storage.close()


def test_filter_before_limit(history):
    params = {"rule": "network_layer_signal", "limit": 1}
    url = "/api/alerts/history"
    assert history.get(url, params=params).json()["alerts"][0]["title"] == "WireAuth warning"
    response = history.get(url, params={**params, "code_color": "green"})
    assert [a["title"] for a in response.json()["alerts"]] == ["WireAuth recovered"]
    assert history.get(url, params={"rule": "probe:stale_deploy"}).json()["count"] == 0
    assert history.get(url, params={"rule": "network_layer"}).json()["count"] == 0


def test_select_and_reopen_rule_history(browser, history):
    def serve(route):
        url = urlsplit(route.request.url)
        response = history.get(url.path + "?" + url.query)
        route.fulfill(status=response.status_code, body=response.content,
                      content_type=response.headers["content-type"])

    with browser.new_context(viewport={"width": 320, "height": 744}) as ctx:
        ctx.route("**/*", serve)
        page = ctx.new_page()
        page.goto("http://dashboard.test/alerts?code_color=green&window=86400")
        rule = page.locator("#alerts-rule")
        assert rule.locator("option").all_text_contents() == [
            "all", "Network signal (incl. WireAuth)", "probe:disk_usage",
        ]
        rule.select_option("network_layer_signal")
        page.get_by_text("WireAuth recovered", exact=True).wait_for()
        assert page.locator(".alert-title").all_text_contents() == ["WireAuth recovered"]
        assert parse_qs(urlsplit(page.url).query) == {
            "rule": ["network_layer_signal"], "code_color": ["green"], "window": ["86400"],
        }
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        bookmark = ctx.new_page()
        bookmark.goto(page.url)
        bookmark.get_by_text("WireAuth recovered", exact=True).wait_for()
        assert bookmark.locator("#alerts-rule").input_value() == "network_layer_signal"
        assert bookmark.locator("#history-body .alert-title").all_text_contents() == [
            "WireAuth recovered",
        ]

        page.locator("#alerts-severity").select_option("warn")
        page.get_by_text("WireAuth warning", exact=True).wait_for()
        assert "code_color" not in urlsplit(page.url).query
        rule.select_option("probe:disk_usage")
        page.get_by_text("Disk warning", exact=True).wait_for()
        assert parse_qs(urlsplit(page.url).query)["rule"] == ["probe:disk_usage"]
        rule.select_option("")
        page.get_by_text("WireAuth warning", exact=True).wait_for()
        assert "rule" not in parse_qs(urlsplit(page.url).query)

        bookmark.goto("http://dashboard.test/alerts?rule=absent")
        bookmark.get_by_text("no matching alerts").wait_for()
        assert bookmark.locator("#alerts-rule").input_value() == "absent"
