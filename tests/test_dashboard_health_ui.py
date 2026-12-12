"""Chromium coverage for following the dashboard's health signal."""

import time
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.config import Config, NodeConfig
from monad_ops.state import State


@pytest.mark.parametrize("width", [320, 1440])
def test_health_links_follow_the_latest_status(browser, width):
    cfg = Config(node=NodeConfig(name="fixture"))
    client = TestClient(build_app(State(), cfg, enricher=None, labels=None))
    snapshot = client.get("/api/state").json()
    now_ms = int(time.time() * 1000)

    def alert(rule, severity, title, age_s):
        return {
            "rule": rule, "severity": severity, "title": title, "ts_ms": now_ms - age_s * 1000,
        }

    warning = alert("network_layer_signal", "warn", "WireAuth session timeouts", 90)
    newer_warning = alert("cpu", "warn", "Processor pressure", 60)
    recovered = alert("cpu", "recovered", "Processor recovered", 50)
    expired = alert("disk", "warn", "Old disk warning", 86401)
    critical = alert("panic", "critical", "Consensus panic", 30)
    snapshot["current_alerts"] = [expired, warning, newer_warning, recovered]
    snapshot["health_alert"] = warning
    historical = list(snapshot["current_alerts"])
    disconnected = False

    def serve(route):
        url = urlsplit(route.request.url)
        if url.path == "/api/state":
            if disconnected:
                route.fulfill(status=503, body="Unavailable")
            else:
                route.fulfill(json=snapshot)
            return
        if url.path == "/api/alerts":
            route.fulfill(json=snapshot["current_alerts"])
            return
        if url.path == "/api/alerts/history":
            params = parse_qs(url.query)
            severity = params.get("severity", [""])[0]
            rule = params.get("rule", [""])[0]
            floor = int(params.get("from_ts_ms", ["0"])[0])
            rows = [
                row for row in reversed(historical)
                if (not severity or row["severity"] == severity) and row["ts_ms"] >= floor
                and (not rule or row["rule"] == rule)
            ]
            route.fulfill(json={"alerts": rows, "count": len(rows)})
            return
        if url.path.startswith("/api/"):
            route.fulfill(status=503, body="Unused fixture endpoint")
            return
        response = client.get(url.path)
        route.fulfill(status=response.status_code, body=response.content,
                      content_type=response.headers["content-type"])

    with browser.new_context(
        viewport={"width": width, "height": 844}, reduced_motion="reduce",
    ) as ctx:
        ctx.route("**/*", serve)
        page = ctx.new_page()
        page.goto("http://dashboard.test/")
        pill = page.locator("#health-pill")
        page.wait_for_function("document.querySelector('#health-pill').classList.contains('warn')")
        assert pill.get_attribute("href") == "/alerts?severity=warn&window=86400"
        row = page.locator("#current-warning")
        assert "WireAuth session timeouts" in row.inner_text()

        pill.focus()
        page.keyboard.press("Enter")
        row.wait_for()
        assert row.evaluate(
            "el => { const r = el.getBoundingClientRect(); "
            "return r.bottom > 0 && r.top < innerHeight; }"
        )
        assert urlsplit(page.url).path == "/"

        history = ctx.new_page()
        history.goto("http://dashboard.test" + pill.get_attribute("href"))
        history.get_by_text("WireAuth session timeouts").wait_for(timeout=5000)
        assert history.locator("#alerts-severity").input_value() == "warn"
        assert history.locator("#alerts-window").input_value() == "86400"
        assert history.get_by_text("Processor recovered").count() == 0
        assert history.get_by_text("Old disk warning").count() == 0
        history.close()

        info_rows = [alert("version_watch", "info", f"Version check {n}", n) for n in range(10)]
        snapshot["current_alerts"] = info_rows
        historical.extend(info_rows)
        page.evaluate("fetchState()")
        assert pill.get_attribute("href") == (
            "/alerts?severity=warn&window=86400&rule=network_layer_signal"
        )
        assert row.count() == 0
        assert page.locator("#alerts-list li").count() == 10
        pill.click()
        page.get_by_text("WireAuth session timeouts").wait_for(timeout=5000)
        assert page.locator("#alerts-rule").input_value() == "network_layer_signal"
        page.go_back()

        snapshot["current_alerts"].append(critical)
        snapshot["health_alert"] = critical
        page.evaluate("Promise.all([fetchState(), fetchIncidents()])")
        assert pill.get_attribute("href") == "/alerts?severity=critical"
        assert row.count() == 0
        pill.click()
        incidents = page.locator("#incidents-card")
        assert "Consensus panic" in incidents.inner_text()
        assert incidents.evaluate("el => el.getBoundingClientRect().top < innerHeight")
        assert urlsplit(page.url).path == "/"

        cleared = alert("network_layer_signal", "recovered", "WireAuth recovered", 10)
        restart = alert("process_restart", "warn", "Service restart detected", 8)
        snapshot["current_alerts"] = [expired, warning, newer_warning, recovered, cleared, restart]
        snapshot["health_alert"] = None
        page.evaluate("fetchState()")
        assert pill.get_attribute("href") == "/alerts"
        assert pill.locator(".label").text_content() == "healthy"
        assert "Service restart detected" in page.locator("#alerts-list").inner_text()

        snapshot["current_alerts"] = [warning]
        snapshot["health_alert"] = warning
        page.evaluate("fetchState()")
        assert pill.get_attribute("href") == "/alerts?severity=warn&window=86400"
        disconnected = True
        page.evaluate("fetchState()")
        assert pill.get_attribute("href") == "/alerts"
        assert pill.locator(".label").text_content() == "disconnected"
        assert row.count() == 0
