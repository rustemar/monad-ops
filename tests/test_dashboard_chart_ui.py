"""Chromium regression coverage for selecting a chart window with no data."""

from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient

from monad_ops.api.app import build_app
from monad_ops.config import Config, NodeConfig
from monad_ops.state import State


def test_empty_chart_window_clears_previous_samples(browser):
    from playwright.sync_api import expect

    client = TestClient(build_app(State(), Config(node=NodeConfig(name="fixture")),
                                  enricher=None, labels=None))
    initial_start = 1_769_904_001_000  # 2026-02-01 00:00:01 UTC
    empty_start = 1_767_225_601_000  # 2026-01-01 00:00:01 UTC
    restore_start = 1_772_323_201_000  # 2026-03-01 00:00:01 UTC
    failed_start = 1_775_001_601_000  # 2026-04-01 00:00:01 UTC
    delayed_start = 1_777_593_601_000  # 2026-05-01 00:00:01 UTC
    duration_ms = 3_600_000
    series_paths = {
        "/api/blocks/sampled", "/api/bft_series", "/api/reorg_series", "/api/base_fee_series",
    }
    delayed_requests = []

    def serve(route):
        url = urlsplit(route.request.url)
        if url.path in series_paths:
            start = int(parse_qs(url.query)["from_ts_ms"][0])
            if url.path == "/api/blocks/sampled" and start == failed_start:
                route.fulfill(status=503, body="Unavailable")
                return
            if url.path == "/api/blocks/sampled" and start == delayed_start:
                delayed_requests.append(route)
                return
            sample_count = {initial_start: 2, restore_start: 3}.get(start, 0)
            bins = [{
                "t": start + i * 60_000, "n_last": 1234 + i,
                "rtp_avg": 28, "rtp_p95": 36, "tx": 23 + i * 7,
                "state_reset_us": 10, "tx_exec_us": 20, "commit_us": 30,
            } for i in range(sample_count)]
            route.fulfill(json={"bin_ms": 60_000, "bins": bins})
            return
        if url.path.startswith("/api/"):
            route.fulfill(status=503, body="Unused fixture endpoint")
            return
        response = client.get(url.path)
        route.fulfill(status=response.status_code, body=response.content,
                      content_type=response.headers["content-type"])

    with browser.new_context(
        viewport={"width": 412, "height": 820}, timezone_id="UTC", reduced_motion="reduce",
    ) as context:
        context.route("**/*", serve)
        page = context.new_page()
        page.clock.set_fixed_time(datetime(2026, 12, 13, tzinfo=UTC))
        page.goto(f"http://dashboard.test/?range=custom&from={initial_start}"
                  f"&to={initial_start + duration_ms}")
        toolbar = page.locator("#charts-range-hint")
        caption_selectors = ("#chart-vtp-hint", "#chart-basefee-hint")

        def verify_chart_data(count):
            chart_data = page.evaluate("""() => {
                return ['chart-rtp', 'chart-tx', 'chart-exec', 'chart-strain'].map(id => {
                    const chart = Chart.getChart(id);
                    return [chart.data.labels.length, chart._binTimes.length,
                            chart._binBlocks.length,
                            ...chart.data.datasets.map(dataset => dataset.data.length)];
                });
            }""")
            assert chart_data == [[count] * n for n in (5, 4, 6, 4)]
            assert page.locator("#spark-rtp svg, #spark-tx svg").count() == (2 if count else 0)

        def fill_range(start):
            for selector, timestamp in (("#custom-from", start),
                                        ("#custom-to", start + duration_ms)):
                value = datetime.fromtimestamp(timestamp / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%S")
                page.locator(selector).fill(value)

        def apply_range(start):
            fill_range(start)
            with page.expect_response(lambda response: (
                urlsplit(response.url).path == "/api/blocks/sampled"
                and f"from_ts_ms={start}" in response.url
            )) as capture:
                page.locator("#custom-apply").click()
            return capture.value

        expect(toolbar).to_have_text("02-01 00:00 → 02-01 01:00 · binned 1min · 2 points")
        verify_chart_data(2)

        page.locator("#custom-toggle").click()
        response = apply_range(empty_start)
        assert response.status == 200 and response.json()["bins"] == []
        expect(toolbar).to_have_text("01-01 00:00 → 01-01 01:00 · no data yet")
        verify_chart_data(0)
        for selector in caption_selectors:
            expect(page.locator(selector)).to_contain_text("01-01 00:00 → 01-01 01:00")

        assert apply_range(restore_start).status == 200
        restored_caption = "03-01 00:00 → 03-01 01:00 · binned 1min · 3 points"
        expect(toolbar).to_have_text(restored_caption)
        verify_chart_data(3)
        tx_spark_points = page.locator("#spark-tx polyline").get_attribute("points").split()
        assert len({point.split(",")[1] for point in tx_spark_points}) == 3

        assert apply_range(failed_start).status == 503
        expect(toolbar).to_have_text(restored_caption)
        verify_chart_data(3)
        for selector in caption_selectors:
            expect(page.locator(selector)).to_contain_text("03-01 00:00 → 03-01 01:00")

        fill_range(delayed_start)
        with page.expect_request(lambda request: (
            urlsplit(request.url).path == "/api/blocks/sampled"
            and f"from_ts_ms={delayed_start}" in request.url
        )):
            page.locator("#custom-apply").click()
        fill_range(restore_start)
        page.locator("#custom-apply").click()
        assert len(delayed_requests) == 1
        delayed_requests[0].fulfill(json={"bin_ms": 60_000, "bins": []})
        delayed_key = f"c:{delayed_start}-{delayed_start + duration_ms}"
        page.wait_for_function("key => _chartsCache.has(key)", arg=delayed_key)
        assert toolbar.inner_text() == restored_caption
        verify_chart_data(3)
