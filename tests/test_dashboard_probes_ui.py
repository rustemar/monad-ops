"""Chromium coverage for reading public Host Probes results on a phone."""

from urllib.parse import urlsplit

from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.api.routes import node as node_api
from monad_ops.collector.probes import ProbeResult
from monad_ops.config import Config, NodeConfig
from monad_ops.state import State


def test_host_probe_summaries_fit_mobile_and_desktop(browser, monkeypatch):
    monkeypatch.setattr(node_api, "_PROBES_TTL", 0)
    state = State()
    state.set_probes([
        ProbeResult("udp_config", "ok", "UDP configured", {}),
        ProbeResult("triedb_migration", "warn", (
            "Migration warning. The current snapshot is still served while the writer "
            "checks the next archive segment for consistency."
        ), {}),
        ProbeResult("services", "unknown", (
            "Service status unavailable. The observed diagnostic code is "
            "service-state-result-with-an-unusually-long-unbroken-token."
        ), {}),
        ProbeResult("stale_deploy", "warn", "Dashboard restart pending", {}),
    ])
    client = TestClient(build_app(state, Config(node=NodeConfig(name="fixture")),
                                  enricher=None, labels=None))

    def serve(route):
        path = urlsplit(route.request.url).path
        if path.startswith("/api/") and path != "/api/probes":
            route.fulfill(status=503, body="Unused fixture endpoint")
            return
        response = client.get(path)
        route.fulfill(status=response.status_code, body=response.content,
                      content_type=response.headers["content-type"])

    with browser.new_context(viewport={"width": 320, "height": 820}) as context:
        context.route("**/*", serve)
        page = context.new_page()
        with page.expect_response(lambda r: urlsplit(r.url).path == "/api/probes") as captured:
            page.goto("http://dashboard.test/")
        api_rows = captured.value.json()["probes"]
        assert any(row["name"] == "stale_deploy" for row in api_rows)
        expected = [row for row in api_rows if row["name"] != "stale_deploy"]
        rows = page.locator("#probes-list li")
        rows.locator(".probe-summary").first.wait_for()

        for width in (320, 390, 430, 480, 768, 1440):
            page.set_viewport_size({"width": width, "height": 820})
            rendered = rows.evaluate_all("""rows => rows.map(row => {
                const status = row.querySelector('.status');
                const name = row.querySelector('.probe-name');
                const summary = row.querySelector('.probe-summary');
                const range = document.createRange();
                range.selectNodeContents(summary);
                const textRects = Array.from(range.getClientRects());
                const card = row.closest('.card').getBoundingClientRect();
                const [s, n, d] = [status, name, summary].map(e => e.getBoundingClientRect());
                return {
                    result: {name: name.textContent, status: status.textContent,
                             summary: summary.textContent},
                    fits: textRects.every(r => r.left >= card.left && r.right <= card.right &&
                                              r.left >= 0 && r.right <= innerWidth),
                    statusAndNameShareLine:
                        s.top < n.bottom && n.top < s.bottom && s.right <= n.left,
                    summaryBelow: d.top >= Math.max(s.bottom, n.bottom),
                    summaryAlongside: d.left >= n.right && d.top < n.bottom && n.top < d.bottom,
                    textLines: textRects.length,
                };
            })""")
            assert [row["result"] for row in rendered] == expected
            for row in rendered:
                assert row["fits"], (width, row["result"])
                assert row["statusAndNameShareLine"]
                assert row["summaryBelow" if width <= 480 else "summaryAlongside"]
            if width <= 480:
                assert all(row["textLines"] > 1 for row in rendered
                           if row["result"]["status"] in {"unknown", "warn"})

        page.set_viewport_size({"width": 320, "height": 820})
        state.set_probes([])
        page.evaluate("fetchProbes()")
        assert rows.count() == 1
        empty = page.locator("#probes-list li.empty")
        assert empty.inner_text() == "no probes configured"
