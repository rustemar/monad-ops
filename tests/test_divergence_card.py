"""Recorded rule transitions drive the dashboard card and severity chart."""

import time
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.config import Config, NodeConfig
from monad_ops.parser import parse_exec_block
from monad_ops.rules.events import Severity
from monad_ops.rules.reorg import ReorgRule
from monad_ops.state import State
from monad_ops.storage import Storage


@pytest.mark.parametrize(("threshold", "window", "ages", "warnings", "explanation"), [
    (3, 1800, [14400, 10800, 7200, 3600], 0, "3 divergences within 30 min"),
    (2, 91, [200, 160, 130, 110], 1, "2 divergences within 91 s"),
    (1, 60, [60], 1, "1 divergence within 1 min"),
])
def test_recorded_cluster_warnings(
    browser, tmp_path, threshold, window, ages, warnings, explanation,
):
    config = Config(node=NodeConfig(name="fixture"))
    config.rules.reorg.cluster_threshold = threshold
    config.rules.reorg.cluster_window_sec = window

    storage = Storage(tmp_path / "alerts.db")
    state = State(storage=storage)
    rule = ReorgRule(cluster_threshold=threshold, cluster_window_sec=window)
    state.attach_reorg_rule(rule)
    sample = Path(__file__).parent / "fixtures" / "execution_sample_0160.log"
    block = parse_exec_block(sample.read_text().splitlines()[0])
    now = int(time.time())
    for i, age in enumerate(ages):
        first = replace(block, block_number=i, timestamp_ms=(now - age) * 1000)
        assert rule.on_block(first) is None
        event = rule.on_block(replace(first, block_id="changed"))
        storage.write_alert(event, ts=now - age)
    # Earlier releases emitted CRITICAL. Its chart bucket remains part of the public API.
    archive_ts = (now // 60 - 2 * 24 * 60) * 60
    storage.write_alert(replace(event, severity=Severity.CRITICAL), ts=archive_ts)
    app = build_app(state, config, enricher=None, labels=None)
    viewport = {"width": 390, "height": 844}
    with TestClient(app) as client, browser.new_context(viewport=viewport) as ctx:
        def serve(route):
            url = urlsplit(route.request.url)
            response = client.get(url.path + "?" + url.query)
            route.fulfill(status=response.status_code, body=response.content,
                          content_type=response.headers["content-type"])

        ctx.route("**/*", serve)
        page = ctx.new_page()
        page.goto("http://dashboard.test/")
        card = page.locator("#integrity-card")
        expected = f"{len(ages)} in last 24h · {warnings} cluster warning"
        if warnings != 1:
            expected += "s"
        page.get_by_text(expected, exact=True).wait_for()
        assert ("has-recent-reorg-warn" in card.get_attribute("class").split()) == (warnings > 0)
        assert explanation in " ".join(card.inner_text().split())
        page.wait_for_function("Chart.getChart('chart-reorg-events') !== undefined")
        assert page.evaluate("""() => Chart.getChart('chart-reorg-events').data.datasets.map(
            d => [d.label, d.data.reduce((sum, value) => sum + value, 0)])""") == [
            ["INFO", len(ages) - warnings], ["WARN / CRITICAL", warnings],
        ]
        archive = client.get("/api/reorg_series", params={
            "from_ts_ms": archive_ts * 1000, "to_ts_ms": (archive_ts + 60) * 1000,
        }).json()
        assert archive["bins"] == [{"t": archive_ts * 1000, "single": 0, "cluster": 1}]
    storage.close()
