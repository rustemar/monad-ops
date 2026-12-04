"""Response-shape smoke tests for the FastAPI app.

Validates that every public endpoint returns the expected status code,
content-type, and (for JSON endpoints) top-level keys.  Does NOT
exercise business logic — that lives in test_storage / test_rules.

Uses httpx.AsyncClient with ASGITransport so the full ASGI stack
(middleware, exception handlers, static file mounts) is exercised
without a real TCP socket.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

from monad_ops import cli
from monad_ops.api.app import build_app
from monad_ops.api.routes import blocks as blocks_api
from monad_ops.collector.probes import ProbeResult
from monad_ops.collector.reference_rpc import ReferenceSample
from monad_ops.collector.validator_set import ValidatorSetSnapshot
from monad_ops.config import Config, NodeConfig
from monad_ops.rules.events import AlertEvent, Severity
from monad_ops.state import State
from monad_ops.storage import Storage

# Words the public pages must never contain. The list is operator-local
# (tests/private_names.txt, one per line, gitignored) so it never enters
# the repository; without the file the checks are skipped.
_PRIVATE_NAMES_FILE = Path(__file__).with_name("private_names.txt")


def _private_names() -> tuple[str, ...]:
    if not _PRIVATE_NAMES_FILE.exists():
        return ()
    lines = _PRIVATE_NAMES_FILE.read_text(encoding="utf-8").splitlines()
    return tuple(w.strip() for w in lines if w.strip() and not w.startswith("#"))


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _minimal_config() -> Config:
    return Config(node=NodeConfig(name="test-node", rpc_url="http://127.0.0.1:9999"))


def _config_with_operator(handle: str = "rustemar") -> Config:
    from monad_ops.config import OperatorConfig
    cfg = _minimal_config()
    cfg.operator = OperatorConfig(
        enabled=True, handle=handle, region="EU", chain="testnet",
        since_date="2026-04-14",
        public_repo="https://github.com/rustemar/monad-ops",
    )
    return cfg


@pytest.fixture()
def client_with_operator(state_with_storage: State) -> httpx.AsyncClient:
    app = build_app(state_with_storage, _config_with_operator(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    return httpx.AsyncClient(transport=transport, base_url="http://testserver")


@pytest.fixture()
def state_with_storage(tmp_path: Path) -> State:
    storage = Storage(tmp_path / "state.db")
    state = State(storage=storage)
    return state


@pytest.fixture()
def client(state_with_storage: State) -> httpx.AsyncClient:
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    return httpx.AsyncClient(transport=transport, base_url="http://testserver")


# ---------------------------------------------------------------------------
# JSON endpoint shapes
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_healthz_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/healthz")
    assert r.status_code == 200
    body = r.json()
    assert body == {"ok": True}


@pytest.mark.asyncio
async def test_api_state_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/state")
    assert r.status_code == 200
    body = r.json()
    # Top-level keys that the dashboard depends on.
    expected_keys = {
        "node_name", "started_at", "uptime_sec", "blocks_seen",
        "last_block", "last_block_seen_ms", "last_block_age_sec",
        "blocks_per_sec_1m", "rtp_avg_1m", "rtp_avg_5m", "rtp_max_1m",
        "tx_per_sec_1m", "gas_per_sec_1m",
        "tps_effective_peak_1m", "tps_effective_avg_1m", "tps_eff_peak_block",
        "gas_per_sec_effective_peak_1m", "gas_eff_peak_block",
        "reorg_count", "recent_reorgs_24h",
        "last_reorg_number", "last_reorg_old_id",
        "last_reorg_new_id", "last_reorg_ts_ms",
        "reference_block", "reference_checked_ms", "reference_error",
        "reference_local_at_sample", "maintenance_until",
        "current_alerts", "epoch", "consensus",
    }
    assert expected_keys <= set(body.keys())
    assert body["last_block_age_sec"] is None
    assert body["maintenance_until"] is None
    assert body["reference_age_sec"] is None
    assert body["reference_stale_after_sec"] == 57
    assert body["node_name"] == "test-node"
    # Epoch is a nested dict.
    assert isinstance(body["epoch"], dict)
    assert {"number", "blocks_in", "typical_length", "eta_sec"} <= set(body["epoch"].keys())
    # Consensus is a nested dict — Foundation's <3% headline KPI plus
    # the operator-side complement (this node's pacemaker fires).
    assert isinstance(body["consensus"], dict)
    assert {
        "validator_timeout_pct_5m",
        "local_timeout_per_min_5m",
        "rounds_observed_5m",
        "local_timeouts_5m",
    } <= set(body["consensus"].keys())


@pytest.mark.asyncio
@pytest.mark.parametrize(("timestamp_ms", "age_sec"), [
    (198_766, 1.234),
    (200_000, 0),
    (200_001, None),
])
async def test_last_block_age_uses_server_clock(
    client, state_with_storage, monkeypatch, timestamp_ms, age_sec,
):
    from monad_ops.parser import ExecBlock

    state_with_storage.add_block(ExecBlock(
        block_number=1234, block_id="0x" + "a" * 64,
        timestamp_ms=timestamp_ms, tx_count=1, retried=0,
        retry_pct=0.0, state_reset_us=1, tx_exec_us=1, commit_us=1,
        total_us=3, tps_effective=1, tps_avg=1, gas_used=1,
        gas_per_sec_effective=1, gas_per_sec_avg=1, active_chunks=0,
        storage_cache_size=0,
    ))
    monkeypatch.setattr(blocks_api, "time_ns", lambda: 200_000 * 1_000_000)
    response = await client.get("/api/state")
    response.raise_for_status()
    payload = response.json()
    assert payload["last_block"] == 1234
    assert payload["last_block_seen_ms"] == timestamp_ms
    assert payload["last_block_age_sec"] == age_sec


@pytest.mark.asyncio
@pytest.mark.parametrize(("poll_sec", "checked_ms", "local", "age", "stale_after"), [
    (1, 200_000, 99, 0, 27),           # Collector clamps polling to five seconds.
    (15, 142_999, 99, 57.001, 57),     # Preserve precision through the boundary.
    (60, 140_000, 99, 60, 192),        # A longer polling interval allows older samples.
    (15, 200_001, 99, None, 57),       # Future timestamp.
    (15, 0, 99, None, 57),             # No timestamp.
    (15, 140_000, None, None, 57),     # An incomplete pair has no comparison age.
])
async def test_reference_comparison_age(monkeypatch, poll_sec, checked_ms, local, age, stale_after):
    cfg = _minimal_config()
    cfg.node.reference_poll_sec = poll_sec
    state = State(storage=None)
    state.set_reference(ReferenceSample(100, checked_ms, None, local_at_sample=local))
    monkeypatch.setattr(blocks_api, "time_ns", lambda: 200_000 * 1_000_000)
    app = build_app(state, cfg, enricher=None, labels=None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver",
    ) as client:
        response = await client.get("/api/state")
    response.raise_for_status()
    payload = response.json()
    assert payload["reference_age_sec"] == age
    assert payload["reference_stale_after_sec"] == stale_after
    assert payload["reference_block"] == 100
    assert payload["reference_local_at_sample"] == local
    assert payload["reference_checked_ms"] == checked_ms


@pytest.mark.asyncio
async def test_enrichment_status_disabled(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/enrichment/status")
    assert r.status_code == 200
    body = r.json()
    assert body["enabled"] is False


class _StubEnricher:
    """Only the attribute the endpoint reads."""

    stats = {
        "queue_size": 0, "attempts": 100, "succeeded": 98,
        "failed": 2, "dropped": 0,
    }


def _enriched_client(state: State) -> httpx.AsyncClient:
    app = build_app(state, _minimal_config(), enricher=_StubEnricher(), labels=None)
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver",
    )


@pytest.mark.asyncio
async def test_enrichment_status_unknown_until_the_rule_first_samples(
    state_with_storage: State,
) -> None:
    """The worker starts before the rule's first tick, so the tile must
    have a health block to render from on the very first fetch."""
    async with _enriched_client(state_with_storage) as client:
        body = (await client.get("/api/enrichment/status")).json()
    assert body["enabled"] is True
    assert body["attempts"] == 100
    assert body["checked_at"] is None
    assert body["health"]["status"] == "unknown"
    assert body["health"]["fail_pct"] is None


@pytest.mark.asyncio
async def test_enrichment_status_carries_the_rule_verdict(
    state_with_storage: State,
) -> None:
    from monad_ops.rules.enrichment import EnrichmentHealthRule

    rule = EnrichmentHealthRule()
    rule.on_sample(attempts=0, failed=0, dropped=0, queue_size=0)
    rule.on_sample(attempts=100, failed=100, dropped=0, queue_size=0)
    state_with_storage.set_enrichment_health(rule.health)

    async with _enriched_client(state_with_storage) as client:
        body = (await client.get("/api/enrichment/status")).json()
    assert body["health"]["status"] == "failing"
    assert body["health"]["failing"] is True
    assert body["health"]["fail_pct"] == 100.0
    assert body["checked_at"] is not None
    # Lifetime counters keep coming from the worker, not the rule.
    assert body["succeeded"] == 98


@pytest.mark.asyncio
async def test_api_validator_set_unknown_until_first_probe(
    client: httpx.AsyncClient,
) -> None:
    r = await client.get("/api/validator_set")
    assert r.status_code == 200
    body = r.json()
    # Before validator_set_loop has run the tile shows "unknown" with
    # the protocol constants still populated so the popup can render
    # the protocol-constants block without waiting for a real probe.
    assert body["enabled"] is True
    assert body["status"] == "unknown"
    assert body["active_valset_cap"] == 200
    assert body["active_validator_stake_mon"] == 10_000_000
    assert body["min_auth_address_stake_mon"] == 100_000
    assert body["operator"] is None
    assert body["finalized_block"] is None
    assert body["checked_at"] is None


@pytest.mark.asyncio
async def test_api_validator_set_serializes_snapshot(
    client: httpx.AsyncClient, state_with_storage: State,
) -> None:
    """After ``state.set_validator_set`` is populated the endpoint
    returns the snapshot fields, with ``lowest_active_stake_wei``
    stringified to dodge JSON int-overflow on uint256."""
    snap = ValidatorSetSnapshot(
        epoch=545,
        in_epoch_delay=False,
        consensus_count=200,
        execution_count=208,
        bench_count=8,
        lowest_active_stake_wei=11_000_000 * 10**18,
        status="ok",
        error=None,
    )
    state_with_storage.set_validator_set(snap)
    r = await client.get("/api/validator_set")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["epoch"] == 545
    assert body["consensus_count"] == 200
    assert body["execution_count"] == 208
    assert body["bench_count"] == 8
    # uint256 is serialised as a string so the JS BigInt parses it
    # without loss; raw int would silently round above 2^53.
    assert body["lowest_active_stake_wei"] == str(11_000_000 * 10**18)
    assert body["operator"] is None
    assert body["finalized_block"] is None
    assert body["checked_at"] is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(("active", "weight"), [(True, 11_000_000 * 10**18 + 1), (False, 0),
                                                (None, None)])
async def test_operator_set_json_preserves_unknown_and_precision(
    state_with_storage: State, active: bool | None, weight: int | None,
) -> None:
    config = _minimal_config()
    validator_id = 2**64 - 1
    config.validator_set.validator_id = validator_id
    snapshot = ValidatorSetSnapshot(
        epoch=1695, in_epoch_delay=False, consensus_count=195, execution_count=203,
        bench_count=8, lowest_active_stake_wei=None, status="ok", finalized_block=84_706_697,
        validator_id=validator_id, validator_active=active, validator_weight_wei=weight,
    )
    state_with_storage.set_validator_set(snapshot)
    app = build_app(state_with_storage, config, enricher=None, labels=None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver",
    ) as client:
        body = (await client.get("/api/validator_set")).json()
    assert body["operator"] == {
        "id": str(validator_id), "active": active,
        "weight_wei": None if weight is None else str(weight),
    }
    assert (body["epoch"], body["finalized_block"], body["consensus_count"]) == (
        1695, 84_706_697, 195,
    )


@pytest.mark.asyncio
async def test_validator_api_reflects_failed_poll_and_recovery_immediately(
    monkeypatch, state_with_storage: State,
) -> None:
    config = _minimal_config()
    config.validator_set.validator_id = 285
    valid = ValidatorSetSnapshot(
        epoch=1695, in_epoch_delay=False, consensus_count=195, execution_count=203,
        bench_count=8, lowest_active_stake_wei=None, status="ok", finalized_block=84_706_697,
        validator_id=285, validator_active=True, validator_weight_wei=500,
    )
    fetch = AsyncMock(side_effect=[valid, RuntimeError("private RPC diagnostic"), valid])
    monkeypatch.setattr(cli, "fetch_validator_set", fetch)
    app = build_app(state_with_storage, config, enricher=None, labels=None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver",
    ) as client:
        for expected_active in (True, None, True):
            await cli._poll_validator_set(config, state_with_storage)
            body = (await client.get("/api/validator_set")).json()
            assert body["operator"]["id"] == "285"
            assert body["operator"]["active"] is expected_active
            assert body["checked_at"] is not None
            if expected_active is None:
                assert body["error"] == "validator set unavailable" and body["status"] == "unknown"
                assert body["operator"]["weight_wei"] is None
                assert body["epoch"] is None and body["finalized_block"] is None
            else:
                assert body["status"] == "ok" and body["error"] is None
                assert body["operator"]["weight_wei"] == "500"
                assert body["finalized_block"] == 84_706_697
    fetch.assert_awaited_with(
        rpc_url=config.node.rpc_url, timeout_sec=config.validator_set.timeout_sec, validator_id=285,
    )


@pytest.mark.asyncio
async def test_configured_validator_before_first_probe(state_with_storage: State) -> None:
    config = _minimal_config()
    config.validator_set.validator_id = 285
    app = build_app(state_with_storage, config, enricher=None, labels=None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver",
    ) as client:
        body = (await client.get("/api/validator_set")).json()
    assert body["operator"] == {"id": "285", "active": None, "weight_wei": None}
    assert body["finalized_block"] is body["epoch"] is None


@pytest.mark.asyncio
async def test_api_incidents_recovery_path_shape(client: httpx.AsyncClient) -> None:
    """Curated incident-class counter for the dashboard tile + page."""
    r = await client.get("/api/incidents/recovery-path-assertion")
    assert r.status_code == 200
    body = r.json()
    assert body["slug"] == "recovery-path-assertion"
    assert isinstance(body["count"], int) and body["count"] >= 1
    assert body["page_url"] == "/incidents/recovery-path-assertion"
    assert isinstance(body["releases"], list) and all(
        isinstance(r, str) for r in body["releases"]
    )


@pytest.mark.asyncio
async def test_api_replay_index_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/replay")
    assert r.status_code == 200
    body = r.json()
    assert isinstance(body["events"], list)
    # At least the historical Apr 20 stress event is on file from the
    # baseline curation.
    ev = next(e for e in body["events"] if e["id"] == "2026-04-20")
    assert "batches" in ev and len(ev["batches"]) == 3
    assert ev["page_url"] == "/replay/2026-04-20"


@pytest.mark.asyncio
async def test_replay_index_page_renders(client: httpx.AsyncClient) -> None:
    r = await client.get("/replay/")
    assert r.status_code == 200
    body = r.text
    assert "Stress-event replay archive" in body
    assert "/api/window_summary" in body


@pytest.mark.asyncio
async def test_replay_event_page_renders(client: httpx.AsyncClient) -> None:
    r = await client.get("/replay/2026-04-20")
    assert r.status_code == 200
    body = r.text
    assert "Foundation testnet stress test" in body
    assert "epoch 532" in body


@pytest.mark.asyncio
async def test_replay_event_404_on_unknown_id(client: httpx.AsyncClient) -> None:
    r = await client.get("/replay/2099-12-31")
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_incidents_recovery_path_page_renders(client: httpx.AsyncClient) -> None:
    r = await client.get("/incidents/recovery-path-assertion")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]
    body = r.text
    assert "runloop_monad.cpp" in body
    assert "Recovery-path assertion stall class" in body
    # Negative checks: no operator names / Foundation first names slip
    # into the public copy.
    for forbidden in _private_names():
        assert forbidden not in body, f"public page leaks {forbidden!r}"


@pytest.mark.asyncio
async def test_dashboard_links_to_block_walkthrough(client: httpx.AsyncClient) -> None:
    path = "/incidents/block-82700002"
    home = await client.get("/")
    assert f'href="{path}"' in home.text
    page = await client.get(path)
    assert page.status_code == 200
    assert "text/html" in page.headers["content-type"]
    # A fresh installation can still open the evidence from the node that captured it.
    archive = "https://ops.rustemar.dev/api/reorgs/82700002"
    assert f'href="{archive}?window=30"' in page.text
    assert f'href="{archive}/journal"' in page.text
    assert (await client.head(path)).status_code == 200


@pytest.mark.asyncio
async def test_profile_page_renders_for_configured_handle(
    client_with_operator: httpx.AsyncClient,
) -> None:
    r = await client_with_operator.get("/profile/rustemar")
    assert r.status_code == 200
    body = r.text
    assert "Operator profile" in body
    assert "rustemar" in body
    # Forbidden references — operator profile is public and shouldn't
    # leak private handles or Foundation first names.
    for forbidden in _private_names():
        assert forbidden not in body, f"profile leaks {forbidden!r}"


@pytest.mark.asyncio
async def test_profile_page_404_on_unknown_handle(
    client_with_operator: httpx.AsyncClient,
) -> None:
    r = await client_with_operator.get("/profile/someone-else")
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_profile_page_404_when_operator_disabled(
    state_with_storage: State,
) -> None:
    # Default config has operator disabled (empty handle, enabled=true
    # but handle="" → effectively disabled by the route guard).
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.get("/profile/rustemar")
        assert r.status_code == 404


@pytest.mark.asyncio
async def test_api_blocks_returns_list(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/blocks")
    assert r.status_code == 200
    assert isinstance(r.json(), list)


@pytest.mark.asyncio
async def test_api_alerts_returns_list(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/alerts")
    assert r.status_code == 200
    assert isinstance(r.json(), list)


@pytest.mark.asyncio
async def test_base_fee_series_endpoint_shape(client: httpx.AsyncClient) -> None:
    """``/api/base_fee_series`` returns a downsampled per-block series.
    Smoke against fresh DB — empty bins, valid envelope."""
    r = await client.get("/api/base_fee_series?from_ts_ms=1000&to_ts_ms=60001")
    assert r.status_code == 200
    body = r.json()
    assert {"from_ts_ms", "to_ts_ms", "bin_ms", "bins"} <= set(body.keys())
    assert isinstance(body["bins"], list)


@pytest.mark.asyncio
async def test_window_summary_includes_base_fee_aggregate(
    client: httpx.AsyncClient,
) -> None:
    """``/api/window_summary`` carries a ``base_fee`` block with
    avg/min/max in gwei. Empty DB → all zeros, matching the consensus
    block's empty contract."""
    r = await client.get("/api/window_summary?from_ts_ms=1000&to_ts_ms=2000")
    assert r.status_code == 200
    body = r.json()
    assert "base_fee" in body
    base = body["base_fee"]
    assert {"samples", "base_fee_gwei_avg", "base_fee_gwei_min",
            "base_fee_gwei_max"} <= set(base.keys())
    assert base["samples"] == 0


@pytest.mark.asyncio
async def test_bft_series_endpoint_shape(client: httpx.AsyncClient) -> None:
    """``/api/bft_series`` returns a per-minute series for the chart.
    Smoke against fresh DB — empty bins, valid envelope."""
    r = await client.get("/api/bft_series?from_ts_ms=1000&to_ts_ms=60001")
    assert r.status_code == 200
    body = r.json()
    assert {"from_ts_ms", "to_ts_ms", "bin_ms", "bins"} <= set(body.keys())
    assert body["bin_ms"] == 60_000
    assert isinstance(body["bins"], list)


@pytest.mark.asyncio
async def test_bft_series_rejects_oversized_span(client: httpx.AsyncClient) -> None:
    """Span > 33 hours trips the storage cap; better to return 400 than
    an empty payload that would silently mislead a debugger."""
    r = await client.get("/api/bft_series?from_ts_ms=0&to_ts_ms=999999999999")
    assert r.status_code == 400


@pytest.mark.asyncio
async def test_reorg_series_endpoint_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/reorg_series?from_ts_ms=1000&to_ts_ms=60001")
    assert r.status_code == 200
    body = r.json()
    assert {"from_ts_ms", "to_ts_ms", "bin_ms", "bins"} <= set(body.keys())
    assert body["bin_ms"] == 60_000
    assert isinstance(body["bins"], list)


@pytest.mark.asyncio
async def test_reorg_series_rejects_oversized_span(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/reorg_series?from_ts_ms=0&to_ts_ms=999999999999")
    assert r.status_code == 400


@pytest.mark.asyncio
async def test_window_summary_includes_consensus_aggregate(
    state_with_storage: State,
    client: httpx.AsyncClient,
) -> None:
    """``/api/window_summary`` carries a ``consensus`` block with the
    chain-wide validator-timeout %. Smoke-test against a fresh DB
    (no bft data) — the aggregate path must return zeros, not 500."""
    # Window must be > 0 span to pass the validator.
    r = await client.get("/api/window_summary?from_ts_ms=1000&to_ts_ms=2000")
    assert r.status_code == 200
    body = r.json()
    assert "consensus" in body
    consensus = body["consensus"]
    assert {
        "rounds_total", "rounds_tc", "local_timeouts",
        "validator_timeout_pct", "local_timeout_per_min",
        "minutes",
    } <= set(consensus.keys())
    # Empty DB → all zeros, no NaN, no None.
    assert consensus["rounds_total"] == 0
    assert consensus["validator_timeout_pct"] == 0.0


@pytest.mark.asyncio
async def test_api_alerts_history_returns_dict(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/alerts/history")
    assert r.status_code == 200
    body = r.json()
    assert "count" in body
    assert "alerts" in body
    assert isinstance(body["alerts"], list)


@pytest.mark.asyncio
async def test_legacy_deploy_alerts_leave_room_for_node_alerts_after_restart(
    client: httpx.AsyncClient, state_with_storage: State,
) -> None:
    storage = state_with_storage.storage
    assert storage is not None
    disk, deploy = "probe:disk_usage", "probe:stale_deploy"
    for ts, (rule, severity) in enumerate((
        (disk, Severity.WARN), (disk, Severity.RECOVERED),
        (deploy, Severity.WARN), (deploy, Severity.RECOVERED),
    ), start=1):
        storage.write_alert(AlertEvent(rule, severity, rule, rule, ""), ts=ts)

    assert state_with_storage.bootstrap_alerts_from_storage(limit=2) == 2
    state = (await client.get("/api/state")).json()
    recent = (await client.get("/api/alerts?limit=2")).json()
    expected = [(disk, "warn"), (disk, "recovered")]
    for records in (state["current_alerts"], recent):
        assert [(a["rule"], a["severity"]) for a in records] == expected

    for query, severity in (("limit=1", "recovered"), ("code_color=orange&limit=1", "warn")):
        history = (await client.get(f"/api/alerts/history?{query}")).json()
        assert history["count"] == 1
        assert [(a["rule"], a["severity"]) for a in history["alerts"]] == [(disk, severity)]
    assert [(rule, sev) for _, rule, sev, _ in storage.alerts_between(0, 5)] == expected
    retained = storage._conn.execute("SELECT COUNT(*) FROM alerts WHERE rule = ?", (deploy,))
    assert retained.fetchone()[0] == 2


@pytest.mark.asyncio
async def test_alert_endpoints_carry_code_color(
    state_with_storage: State,
) -> None:
    """Every alert payload served by the API must carry a ``code_color``
    field mapping severity onto the Foundation's 2026-03-26
    colour-code vocabulary. Operators read Foundation announcements in
    that language (CODE RED / ORANGE / GREEN) — aligning the local
    dashboard and ``/api/alerts*`` payloads with the same chips removes
    a translation step during incidents.
    """
    # One alert per severity so the mapping is exercised end-to-end.
    state_with_storage.add_alert(AlertEvent(
        rule="assertion", severity=Severity.CRITICAL,
        key="k-crit", title="halt", detail="",
    ))
    state_with_storage.add_alert(AlertEvent(
        rule="retry_spike", severity=Severity.WARN,
        key="k-warn", title="spike", detail="",
    ))
    state_with_storage.add_alert(AlertEvent(
        rule="retry_spike", severity=Severity.RECOVERED,
        key="k-rec", title="normalized", detail="",
    ))
    state_with_storage.add_alert(AlertEvent(
        rule="reference_lag", severity=Severity.INFO,
        key="k-info", title="info", detail="",
    ))

    app = build_app(
        state_with_storage, _minimal_config(), enricher=None, labels=None,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        live = (await c.get("/api/alerts")).json()
        history = (await c.get("/api/alerts/history")).json()["alerts"]
        state_body = (await c.get("/api/state")).json()

    expected = {
        "critical": "red",
        "warn": "orange",
        "recovered": "green",
        "info": "green",
    }
    for payload_name, payload in (
        ("live", live),
        ("history", history),
        ("state.current_alerts", state_body["current_alerts"]),
    ):
        assert payload, f"{payload_name} empty — test setup issue"
        for a in payload:
            assert "code_color" in a, f"missing code_color in {payload_name}: {a}"
            assert a["code_color"] == expected[a["severity"]], (
                f"mismatch in {payload_name}: sev={a['severity']} "
                f"code_color={a['code_color']} (expected {expected[a['severity']]})"
            )


@pytest.mark.asyncio
async def test_api_reorgs_returns_dict(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/reorgs")
    assert r.status_code == 200
    body = r.json()
    assert "count" in body
    assert "reorgs" in body


@pytest.mark.asyncio
async def test_api_reorg_journal_404_without_artifact(
    state_with_storage: State, tmp_path: Path,
) -> None:
    """Endpoint returns 404 when no artifact has been captured yet."""
    journal_dir = tmp_path / "reorgs"
    app = build_app(
        state_with_storage, _minimal_config(),
        enricher=None, labels=None, journal_capture_dir=journal_dir,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.get("/api/reorgs/12345/journal")
        assert r.status_code == 404
        assert "error" in r.json()


@pytest.mark.asyncio
async def test_api_reorg_journal_serves_gzipped_artifact(
    state_with_storage: State, tmp_path: Path,
) -> None:
    """Endpoint serves the gzipped JSONL with an attachment filename."""
    import gzip
    journal_dir = tmp_path / "reorgs"
    journal_dir.mkdir(parents=True)
    payload = b'{"hello":"world"}\n'
    artifact = journal_dir / "12345-1700000000.jsonl.gz"
    with gzip.open(artifact, "wb") as fh:
        fh.write(payload)

    app = build_app(
        state_with_storage, _minimal_config(),
        enricher=None, labels=None, journal_capture_dir=journal_dir,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.get("/api/reorgs/12345/journal")
        assert r.status_code == 200
        # FileResponse adds a Content-Disposition with the filename hint.
        cd = r.headers.get("content-disposition", "")
        assert "reorg-12345.jsonl.gz" in cd
        assert gzip.decompress(r.content) == payload


@pytest.mark.asyncio
async def test_api_reorg_trace_partial_post_window_uses_short_ttl(
    state_with_storage: State,
) -> None:
    """When the post-event window is truncated (tailer hasn't caught up
    to ``block_number + window`` yet), the cache slot must use the
    short TTL so the next call returns the full trace, not a five-minute
    stale partial."""
    from monad_ops.parser import ExecBlock
    from monad_ops.rules.events import AlertEvent, Severity

    storage = state_with_storage.storage
    # Seed blocks 95..102 — leaves the post-side of a window=5 trace
    # truncated for reorg block 100 (only 100..102 ingested, missing
    # 103..105).
    def mk(n: int) -> ExecBlock:
        return ExecBlock(
            block_number=n, block_id=f"0x{n:064x}",
            timestamp_ms=1_700_000_000_000 + n * 400,
            tx_count=1, retried=0, retry_pct=0.0,
            state_reset_us=0, tx_exec_us=0, commit_us=0, total_us=0,
            tps_effective=0, tps_avg=0, gas_used=0,
            gas_per_sec_effective=0, gas_per_sec_avg=0,
            active_chunks=0, storage_cache_size=0,
        )
    for n in range(95, 103):
        storage.write_block(mk(n))
    storage.write_alert(AlertEvent(
        rule="reorg",
        severity=Severity.CRITICAL,
        key=f"reorg:100:{'0x' + 'a' * 64}",
        title="Chain reorg detected",
        detail="Block #100 id changed: 0xaaaa…aaaa → 0xbbbb…bbbb. "
               "Total reorgs observed: 1.",
    ))

    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.get("/api/reorgs/100", params={"window": 5, "level": "full"})
        assert r.status_code == 200

    # Cache shape is {bucket: {key: (stored_at, ttl, value)}}.
    bucket_store = app.state.cache_store["reorg_trace"]
    assert bucket_store, "expected at least one cached reorg trace"
    (_stored_at, ttl_sec, value) = next(iter(bucket_store.values()))
    # Partial TTL is 5 s by definition (see _REORG_TRACE_PARTIAL_TTL).
    assert ttl_sec == pytest.approx(5.0)
    # Sanity: only 8 blocks were ingested (95..102), so the post side is
    # truly truncated for window=5 (would need 95..105).
    assert len(value["blocks"]) == 8


@pytest.mark.asyncio
async def test_api_reorg_trace_never_names_the_proposer_at_public_level(
    state_with_storage: State,
) -> None:
    """The proposer is on-chain public, but a shareable trace that names
    the validator behind a reorg reads as an accusation. level=full is
    local analysis; level=public must not carry it anywhere."""
    from monad_ops.parser import ExecBlock
    from monad_ops.rules.events import AlertEvent, Severity
    from monad_ops.storage import BftBaseFee

    storage = state_with_storage.storage
    def mk(n: int) -> ExecBlock:
        return ExecBlock(
            block_number=n, block_id=f"0x{n:064x}",
            timestamp_ms=1_700_000_000_000 + n * 400,
            tx_count=1, retried=0, retry_pct=0.0,
            state_reset_us=0, tx_exec_us=0, commit_us=0, total_us=0,
            tps_effective=0, tps_avg=0, gas_used=0,
            gas_per_sec_effective=0, gas_per_sec_avg=0,
            active_chunks=0, storage_cache_size=0,
        )
    for n in range(95, 106):
        storage.write_block(mk(n))
    storage.write_alert(AlertEvent(
        rule="reorg", severity=Severity.CRITICAL,
        key=f"reorg:100:{'0x' + 'a' * 64}",
        title="Chain reorg detected", detail="Block #100 id changed",
    ))
    secret = "02" + "f" * 64
    for n in range(95, 106):
        storage.insert_bft_base_fee(BftBaseFee(n, 1_700_000_000_000, 1, secret))

    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        pub = await c.get("/api/reorgs/100", params={"window": 5, "level": "public"})
        full = await c.get("/api/reorgs/100", params={"window": 5, "level": "full"})

    assert pub.status_code == 200 and full.status_code == 200
    # The blunt check: the key must not appear anywhere in the public
    # payload, top level or per block. Asserting on the raw body rather
    # than parsed fields so a future field carrying it also trips this.
    assert secret not in pub.text
    assert pub.json().get("proposer") is None
    assert all("proposer" not in b for b in pub.json()["blocks"])
    # …and full still has it, or the feature does nothing.
    assert full.json()["proposer"] == secret
    assert full.json()["blocks"][0]["proposer"] == secret


@pytest.mark.asyncio
async def test_api_reorg_trace_complete_window_uses_long_ttl(
    state_with_storage: State,
) -> None:
    """A trace whose post-event window is fully populated stays cached
    at the full 5-minute TTL — historical reorgs are immutable."""
    from monad_ops.parser import ExecBlock
    from monad_ops.rules.events import AlertEvent, Severity

    storage = state_with_storage.storage
    def mk(n: int) -> ExecBlock:
        return ExecBlock(
            block_number=n, block_id=f"0x{n:064x}",
            timestamp_ms=1_700_000_000_000 + n * 400,
            tx_count=1, retried=0, retry_pct=0.0,
            state_reset_us=0, tx_exec_us=0, commit_us=0, total_us=0,
            tps_effective=0, tps_avg=0, gas_used=0,
            gas_per_sec_effective=0, gas_per_sec_avg=0,
            active_chunks=0, storage_cache_size=0,
        )
    # Fully ingested 95..105 — covers ±5 around block 100.
    for n in range(95, 106):
        storage.write_block(mk(n))
    storage.write_alert(AlertEvent(
        rule="reorg", severity=Severity.CRITICAL,
        key=f"reorg:100:{'0x' + 'a' * 64}",
        title="Chain reorg detected",
        detail="Block #100 id changed: …",
    ))

    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.get("/api/reorgs/100", params={"window": 5, "level": "full"})
        assert r.status_code == 200

    bucket_store = app.state.cache_store["reorg_trace"]
    (_stored_at, ttl_sec, value) = next(iter(bucket_store.values()))
    assert ttl_sec == pytest.approx(300.0)
    assert len(value["blocks"]) == 11  # 95..105 inclusive


@pytest.mark.asyncio
async def test_api_reorgs_marks_has_journal(
    state_with_storage: State, tmp_path: Path,
) -> None:
    """`/api/reorgs` annotates each row with has_journal based on which
    artifacts exist on disk."""
    import gzip

    from monad_ops.rules.events import AlertEvent, Severity

    # Two reorgs in storage; one has an artifact, one doesn't.
    # Use the storage write_alert path so the row has the canonical
    # `reorg:<n>:<id>` key shape that list_reorgs parses.
    storage = state_with_storage.storage
    for bn, bid in ((100, "0x" + "a" * 64), (200, "0x" + "b" * 64)):
        storage.write_alert(AlertEvent(
            rule="reorg",
            severity=Severity.CRITICAL,
            key=f"reorg:{bn}:{bid}",
            title="Chain reorg detected",
            detail=f"Block #{bn} id changed: 0xaaaa…aaaa → 0xbbbb…bbbb. "
                   "Total reorgs observed: 1.",
        ))

    journal_dir = tmp_path / "reorgs"
    journal_dir.mkdir(parents=True)
    # Only block 100 has a captured artifact.
    with gzip.open(journal_dir / "100-1700000000.jsonl.gz", "wb") as fh:
        fh.write(b'{"x":1}\n')

    app = build_app(
        state_with_storage, _minimal_config(),
        enricher=None, labels=None, journal_capture_dir=journal_dir,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.get("/api/reorgs")
        assert r.status_code == 200
        body = r.json()
        by_block = {row["block_number"]: row for row in body["reorgs"]}
        assert by_block[100]["has_journal"] is True
        assert by_block[200]["has_journal"] is False


@pytest.mark.asyncio
async def test_api_probes_shape(client: httpx.AsyncClient) -> None:
    """Sanitized payload at /api/probes — name/status/summary, no
    operator-sensitive `details` field. The two-tier split (separate
    /public alias) was retired 2026-05-03."""
    r = await client.get("/api/probes")
    assert r.status_code == 200
    body = r.json()
    assert "probes" in body
    assert isinstance(body["probes"], list)
    assert all("details" not in p for p in body["probes"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "summary", "expected"),
    [
        ("ok", "all mounts < 85% (peak 41%)", "disk usage normal"),
        ("warn", "/private/mount 85.0% used", "disk usage warning"),
        ("critical", "/private/mount 96.0% used (20 GB free)", "disk usage critical"),
        ("unknown", "cannot read /private/mount: sensitive error", "disk usage status unavailable"),
        ("future", "unexpected /private/mount 99%", "disk usage status unavailable"),
        ("ok", None, "disk usage normal"),
        (["bad"], "malformed /private/mount 99%", "disk usage status unavailable"),
    ],
)
async def test_disk_probe_public_summary_preserves_status_without_host_details(
    client: httpx.AsyncClient, state_with_storage: State, status, summary, expected,
) -> None:
    disk = ProbeResult("disk_usage", status, summary, {"/private/mount": "details"})
    other = ProbeResult("services", "ok", "3/3 active", {})
    state_with_storage.set_probes([disk, other])

    for endpoint in ("/api/probes", "/api/probes/public"):
        response = await client.get(endpoint)
        assert response.status_code == 200
        probes = {probe["name"]: probe for probe in response.json()["probes"]}
        assert probes["disk_usage"] == {
            "name": "disk_usage", "status": status, "summary": expected,
        }
        assert probes["services"]["summary"] == "3/3 active"
        assert "/private/mount" not in response.text
        assert "99%" not in response.text and "<20%" not in response.text

    # Public sanitization must not rewrite the private source data.
    probes, _ = state_with_storage.probes()
    assert probes[0] is disk and disk.summary == summary
    assert disk.details == {"/private/mount": "details"}


@pytest.mark.asyncio
async def test_api_status_errors_reports_parse_drift(client: httpx.AsyncClient) -> None:
    from monad_ops.parser import drift

    drift.reset()
    try:
        drift.record_ok(drift.EXEC_BLOCK)
        drift.record_drift(drift.CONSENSUS_PROPOSAL, "line", now=lambda: 1_780_000_000.0)
        r = await client.get("/api/status/errors")
        assert r.status_code == 200
        body = r.json()
        assert body["parse_drift"]["total"] == 1
        kinds = body["parse_drift"]["kinds"]
        assert set(kinds) == set(drift.KINDS)
        assert kinds[drift.EXEC_BLOCK] == {"ok": 1, "drift": 0, "last_drift_ms": None}
        assert kinds[drift.CONSENSUS_PROPOSAL] == {
            "ok": 0, "drift": 1, "last_drift_ms": 1_780_000_000_000,
        }
    finally:
        drift.reset()


@pytest.mark.asyncio
async def test_api_probes_public_alias_returns_same_payload(
    client: httpx.AsyncClient,
) -> None:
    """/api/probes/public is kept as a backwards-compat alias for
    pre-2026-05-03 callers (README + bookmarks). Returns the same
    sanitized shape as /api/probes."""
    r1 = await client.get("/api/probes")
    r2 = await client.get("/api/probes/public")
    assert r1.status_code == 200 and r2.status_code == 200
    assert r1.json() == r2.json()


@pytest.mark.asyncio
async def test_api_contracts_labels_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/contracts/labels")
    assert r.status_code == 200
    body = r.json()
    assert "count" in body
    assert "labels" in body


# ---------------------------------------------------------------------------
# HEAD requests return 200 with empty body
# ---------------------------------------------------------------------------

_HEAD_ENDPOINTS = [
    "/healthz",
    "/api/state",
    "/api/blocks",
    "/api/alerts",
    "/api/alerts/history",
    "/api/reorgs",
    "/api/probes",
    "/api/probes/public",
    "/api/contracts/labels",
    "/api/enrichment/status",
    "/api/changes",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", _HEAD_ENDPOINTS)
async def test_head_returns_200(client: httpx.AsyncClient, path: str) -> None:
    r = await client.head(path)
    assert r.status_code == 200
    # HEAD responses must not have a body.
    assert r.content == b""


# ---------------------------------------------------------------------------
# /api/changes — recent commits of the checkout
# ---------------------------------------------------------------------------

_FAKE_COMMITS = [
    {"commit": "bbb2222", "committed_at": 1_789_900_000, "subject": "feat(x): newer"},
    {"commit": "aaa1111", "committed_at": 1_789_800_000, "subject": "fix(y): older"},
]


def _fake_git(monkeypatch, app_mod, *, commits, head, running) -> None:
    """Stand in for the git helpers; full hashes are the short ones padded."""
    def full(h):
        return h * 5 if h else None

    monkeypatch.setattr(app_mod, "_git_recent_commits", lambda limit=8: commits and list(commits))
    monkeypatch.setattr(app_mod, "_git_head", lambda: head)
    monkeypatch.setattr(app_mod, "_git_head_full", lambda: full(head))
    monkeypatch.setattr(app_mod, "_RUNNING_COMMIT", running)
    monkeypatch.setattr(app_mod, "_RUNNING_COMMIT_FULL", full(running))


@pytest.mark.asyncio
async def test_api_changes_shape_and_running_marker(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import monad_ops.api.checkout as app_mod
    _fake_git(monkeypatch, app_mod, commits=_FAKE_COMMITS, head="bbb2222", running="bbb2222")
    r = await client.get("/api/changes")
    assert r.status_code == 200
    d = r.json()
    assert d["enabled"] is True and d["error"] is None
    assert d["commits"] == _FAKE_COMMITS
    assert d["head"] == "bbb2222"
    assert d["running"]["commit"] == "bbb2222"
    assert isinstance(d["running"]["started_at"], float)
    assert d["restart_pending"] is False
    # No operator identity configured -> no repo to link commits to.
    assert d["repo_url"] is None
    # Only hashes, times and subjects reach the wire.
    assert set(d["commits"][0]) == {"commit", "committed_at", "subject"}


@pytest.mark.asyncio
async def test_api_changes_flags_a_checkout_ahead_of_the_process(
    client_with_operator: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import monad_ops.api.checkout as app_mod
    _fake_git(monkeypatch, app_mod, commits=_FAKE_COMMITS, head="bbb2222", running="aaa1111")
    d = (await client_with_operator.get("/api/changes")).json()
    assert d["head"] == "bbb2222" and d["running"]["commit"] == "aaa1111"
    assert d["restart_pending"] is True
    assert d["repo_url"] == "https://github.com/rustemar/monad-ops"


@pytest.mark.asyncio
async def test_api_changes_outside_a_git_checkout(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import monad_ops.api.checkout as app_mod
    _fake_git(monkeypatch, app_mod, commits=None, head=None, running=None)
    r = await client.get("/api/changes")
    assert r.status_code == 200
    d = r.json()
    assert d["enabled"] is False
    assert d["error"] == "not a git checkout"
    assert d["commits"] == [] and d["head"] is None and d["restart_pending"] is False


def test_git_recent_commits_skips_malformed_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    import monad_ops.api.checkout as app_mod
    calls: list[tuple[str, ...]] = []

    def fake_git(*args: str) -> str | None:
        calls.append(args)
        if args[0] == "rev-parse":
            return None  # no upstream -> log HEAD
        return "abc1234\x1f1789900000\x1ffeat: ok\nbroken line\nxyz9876\x1fnotanumber\x1fnope\n"

    monkeypatch.setattr(app_mod, "_git", fake_git)
    rows = app_mod._git_recent_commits(3)
    assert rows == [{"commit": "abc1234", "committed_at": 1789900000, "subject": "feat: ok"}]
    assert calls[-1] == ("log", "-n3", "--format=%h%x1f%ct%x1f%s", "HEAD")


def test_git_recent_commits_prefers_the_pushed_tip(monkeypatch: pytest.MonkeyPatch) -> None:
    import monad_ops.api.checkout as app_mod
    calls: list[tuple[str, ...]] = []

    def fake_git(*args: str) -> str | None:
        calls.append(args)
        return "deadbee" if args[0] == "rev-parse" else ""

    monkeypatch.setattr(app_mod, "_git", fake_git)
    assert app_mod._git_recent_commits(2) == []
    assert calls[-1][-1] == "@{u}"


def test_git_returns_none_when_the_command_cannot_run(monkeypatch: pytest.MonkeyPatch) -> None:
    import subprocess

    import monad_ops.api.checkout as app_mod

    def boom(*a, **kw):
        raise subprocess.TimeoutExpired(cmd="git", timeout=2)

    monkeypatch.setattr(app_mod.subprocess, "check_output", boom)
    assert app_mod._git("rev-parse", "HEAD") is None
    assert app_mod._git_recent_commits() is None
    assert app_mod._asset_version().startswith("dev")


def test_git_recent_commits_parses_real_log() -> None:
    from monad_ops.api.checkout import _git_recent_commits
    rows = _git_recent_commits(3)
    if rows is None:  # e.g. a source tarball without .git
        pytest.skip("not a git checkout")
    assert 1 <= len(rows) <= 3
    assert all(set(r) == {"commit", "committed_at", "subject"} for r in rows)
    assert all(isinstance(r["committed_at"], int) and r["subject"] for r in rows)
    # Newest first, as git log emits them.
    times = [r["committed_at"] for r in rows]
    assert times == sorted(times, reverse=True)


# ---------------------------------------------------------------------------
# Validation: bad query params return 422
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_alerts_history_bad_severity_returns_422(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/alerts/history", params={"severity": "foo"})
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_alerts_history_filters_by_code_color(
    state_with_storage: State,
) -> None:
    """``code_color=`` is the filter an operator reaches for after reading
    a Foundation announcement: CODE RED is one severity, CODE GREEN is
    two, so it cannot be expressed through ``severity=`` alone.
    """
    for sev in (Severity.CRITICAL, Severity.WARN, Severity.INFO, Severity.RECOVERED):
        state_with_storage.add_alert(AlertEvent(
            rule="r", severity=sev, key=f"k-{sev.value}", title=sev.value, detail="",
        ))
    app = build_app(
        state_with_storage, _minimal_config(), enricher=None, labels=None,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        red = (await c.get("/api/alerts/history", params={"code_color": "red"})).json()
        green = (await c.get("/api/alerts/history", params={"code_color": "green"})).json()
        bad = await c.get("/api/alerts/history", params={"code_color": "blue"})
        both = await c.get(
            "/api/alerts/history", params={"code_color": "red", "severity": "warn"},
        )
    assert [a["severity"] for a in red["alerts"]] == ["critical"]
    assert {a["severity"] for a in green["alerts"]} == {"info", "recovered"}
    assert all(a["code_color"] == "green" for a in green["alerts"])
    assert bad.status_code == 422
    assert both.status_code == 422


# ---------------------------------------------------------------------------
# Detail-popup endpoints
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_block_detail_404_on_missing(client: httpx.AsyncClient) -> None:
    # Empty storage — any block_number is absent.
    r = await client.get("/api/blocks/12345")
    assert r.status_code == 404
    body = r.json()
    assert "error" in body


@pytest.mark.asyncio
async def test_api_block_detail_shape_with_data(
    state_with_storage, client: httpx.AsyncClient
) -> None:
    from monad_ops.parser import ExecBlock
    from monad_ops.storage import ContractBlockAgg

    def mk(n, rtp=0.0, tx=10, retried=0):
        return ExecBlock(
            block_number=n, block_id=f"0x{n:064x}",
            timestamp_ms=1776_000_000_000 + n * 400,
            tx_count=tx, retried=retried, retry_pct=rtp,
            state_reset_us=73, tx_exec_us=653, commit_us=448, total_us=1232,
            tps_effective=4594, tps_avg=2435, gas_used=450276,
            gas_per_sec_effective=689, gas_per_sec_avg=365,
            active_chunks=1, storage_cache_size=0,
        )
    # Seed blocks 100..104 and a per-(block, contract) row for block 102.
    for n in range(100, 105):
        state_with_storage.storage.write_block(
            mk(n, rtp=50.0 if n == 102 else 0.0, tx=10, retried=5 if n == 102 else 0)
        )
    state_with_storage.storage.write_tx_contract_block([
        ContractBlockAgg(
            block_number=102, to_addr="0x" + "ab" * 20, tx_count=7, total_gas=1_000_000
        ),
        ContractBlockAgg(block_number=102, to_addr="0x" + "cd" * 20, tx_count=3, total_gas=500_000),
    ])
    r = await client.get("/api/blocks/102", params={"neighbor_window": 2, "top_contracts_limit": 5})
    assert r.status_code == 200
    body = r.json()
    assert set(body.keys()) >= {"block", "top_contracts", "neighbors", "reorg_near"}
    assert body["block"]["n"] == 102
    assert body["block"]["rtp"] == 50.0
    assert len(body["top_contracts"]) == 2
    # Ordered by tx_count DESC; share computed on block.tx_count.
    assert body["top_contracts"][0]["tx_count"] == 7
    assert body["top_contracts"][0]["share"] == 0.7
    # Label is None because no labels registry was provided to build_app.
    assert body["top_contracts"][0]["label"] is None
    # Neighbors span requested window, inclusive.
    assert len(body["neighbors"]) == 5  # 100..104
    assert body["reorg_near"] is None


@pytest.mark.asyncio
async def test_api_block_detail_negative_returns_400(client: httpx.AsyncClient) -> None:
    # FastAPI path param validates int, so negative is accepted only via
    # signed path — our handler checks ``< 0`` explicitly.
    r = await client.get("/api/blocks/-1")
    # Starlette rejects the negative path at routing time (int coerce),
    # returning 404. Either 400 or 404 is an acceptable "not valid" signal.
    assert r.status_code in (400, 404, 422)


@pytest.mark.asyncio
async def test_api_contract_detail_bad_addr_returns_400(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/contracts/not-an-addr")
    assert r.status_code == 400
    assert "error" in r.json()


@pytest.mark.asyncio
async def test_api_contract_detail_shape_empty_window(client: httpx.AsyncClient) -> None:
    # No data — endpoint still returns the full shape with zeros.
    r = await client.get(
        "/api/contracts/0x" + "0" * 40,
        params={"hours": 1},
    )
    assert r.status_code == 200
    body = r.json()
    for k in (
        "to_addr", "window", "stats", "dominance", "peak_block", "rank", "hourly",
        "label", "category",
    ):
        assert k in body
    assert body["to_addr"] == "0x" + "0" * 40
    assert body["stats"]["blocks_appeared"] == 0
    assert body["stats"]["tx_count"] == 0
    assert body["peak_block"] is None
    # Dominance buckets present (3 defaults) but all zero.
    assert len(body["dominance"]) == 3
    for d in body["dominance"]:
        assert d["blocks"] == 0
        assert d["avg_rtp"] == 0.0


@pytest.mark.asyncio
async def test_api_contract_detail_invalid_window(client: httpx.AsyncClient) -> None:
    # to_ts_ms < from_ts_ms → 400.
    r = await client.get(
        "/api/contracts/0x" + "0" * 40,
        params={"from_ts_ms": 2000, "to_ts_ms": 1000},
    )
    assert r.status_code == 400


@pytest.mark.asyncio
async def test_api_contract_detail_empty_hides_rank(
    client: httpx.AsyncClient,
) -> None:
    # iter-11 audit G1-2: rank should be null on an empty contract.
    r = await client.get(
        "/api/contracts/0x" + "0" * 40, params={"hours": 1}
    )
    assert r.status_code == 200
    body = r.json()
    assert body["rank"] is None
    assert body["pattern"] is None


@pytest.mark.asyncio
async def test_api_contract_detail_suppresses_pattern_for_system(
    state_with_storage, tmp_path,
) -> None:
    # Build an app with a labels registry that marks our test address
    # as category=system. With 60 blocks of 1 tx each (uniform hit),
    # storage would flag pattern; API should suppress it.
    from monad_ops.api.app import build_app
    from monad_ops.labels import ContractLabels, Label
    from monad_ops.parser import ExecBlock
    from monad_ops.storage import ContractBlockAgg

    sys_addr = "0x" + "ab" * 20
    labels = ContractLabels({sys_addr: Label(name="Test System", category="system")})

    def mk(n, rtp=0.0, tx=10, retried=0):
        return ExecBlock(
            block_number=n, block_id=f"0x{n:064x}",
            timestamp_ms=1776_000_000_000 + n * 400, tx_count=tx,
            retried=retried, retry_pct=rtp,
            state_reset_us=1, tx_exec_us=1, commit_us=1, total_us=3,
            tps_effective=1, tps_avg=1, gas_used=1,
            gas_per_sec_effective=1, gas_per_sec_avg=1,
            active_chunks=0, storage_cache_size=0,
        )
    for n in range(100, 160):
        state_with_storage.storage.write_block(mk(n, rtp=10.0))
        state_with_storage.storage.write_tx_contract_block([
            ContractBlockAgg(block_number=n, to_addr=sys_addr, tx_count=1, total_gas=21_000),
        ])

    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=labels)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://t"
    ) as c:
        # Fixture timestamps live around 1776_000_000_000; use a 1h
        # window that covers all 60 blocks (~24s span) and stays inside
        # the 30-day API cap.
        base = 1776_000_000_000
        r = await c.get(
            f"/api/contracts/{sys_addr}",
            params={"from_ts_ms": base, "to_ts_ms": base + 3_600_000},
        )
        assert r.status_code == 200
        body = r.json()
        assert body["category"] == "system"
        # Raw storage would flag pattern=uniform here; API suppressed it.
        assert body["pattern"] is None


@pytest.mark.asyncio
async def test_api_detail_endpoints_set_cache_header(
    state_with_storage, client: httpx.AsyncClient,
) -> None:
    # iter-11 audit G1-4: Cache-Control on the two detail endpoints so
    # repeat opens within 30s are served by the browser cache.
    from monad_ops.parser import ExecBlock
    b = ExecBlock(
        block_number=1234, block_id="0x" + "a" * 64,
        timestamp_ms=1776_000_000_000, tx_count=1, retried=0,
        retry_pct=0.0, state_reset_us=1, tx_exec_us=1, commit_us=1,
        total_us=3, tps_effective=1, tps_avg=1, gas_used=1,
        gas_per_sec_effective=1, gas_per_sec_avg=1, active_chunks=0,
        storage_cache_size=0,
    )
    state_with_storage.storage.write_block(b)
    r = await client.get("/api/blocks/1234")
    assert r.status_code == 200
    assert r.headers.get("cache-control") == "private, max-age=30"

    r = await client.get("/api/contracts/0x" + "0" * 40, params={"hours": 1})
    assert r.status_code == 200
    assert r.headers.get("cache-control") == "private, max-age=30"


@pytest.mark.asyncio
async def test_blocks_bad_limit_returns_422(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/blocks", params={"limit": "0"})
    assert r.status_code == 422


# ---------------------------------------------------------------------------
# HTML pages
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_root_returns_html(client: httpx.AsyncClient) -> None:
    r = await client.get("/")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]


@pytest.mark.asyncio
async def test_alerts_page_returns_html(client: httpx.AsyncClient) -> None:
    r = await client.get("/alerts")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]


@pytest.mark.asyncio
async def test_api_docs_page_returns_html(client: httpx.AsyncClient) -> None:
    r = await client.get("/api")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]


# ---------------------------------------------------------------------------
# Static well-known files
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_robots_txt(client: httpx.AsyncClient) -> None:
    r = await client.get("/robots.txt")
    assert r.status_code == 200
    assert "text/plain" in r.headers["content-type"]


@pytest.mark.asyncio
async def test_sitemap_xml(client: httpx.AsyncClient) -> None:
    r = await client.get("/sitemap.xml")
    assert r.status_code == 200
    assert "xml" in r.headers["content-type"]


@pytest.mark.asyncio
async def test_security_txt(client: httpx.AsyncClient) -> None:
    r = await client.get("/.well-known/security.txt")
    assert r.status_code == 200
    assert "text/plain" in r.headers["content-type"]


# ---------------------------------------------------------------------------
# 404 handling
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_unknown_path_returns_404(client: httpx.AsyncClient) -> None:
    r = await client.get("/nonexistent")
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_api_404_returns_json(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/nonexistent")
    assert r.status_code == 404
    body = r.json()
    assert "detail" in body


# ---------------------------------------------------------------------------
# Cache behavior — TTL hit/miss + key isolation
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_state_cache_collapses_concurrent_calls(
    state_with_storage: State,
) -> None:
    """Repeated /api/state hits within TTL share a single snapshot.

    Counts how many times state.snapshot() runs across two near-
    simultaneous requests. With a 1s TTL and no real time elapsing,
    the second request must hit the cache.
    """
    counter = {"snapshot": 0}
    original = state_with_storage.snapshot
    def _wrapped():
        counter["snapshot"] += 1
        return original()
    state_with_storage.snapshot = _wrapped
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r1 = await c.get("/api/state")
        r2 = await c.get("/api/state")
    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r1.json() == r2.json()
    assert counter["snapshot"] == 1


@pytest.mark.asyncio
async def test_api_alerts_cache_isolates_by_limit(
    state_with_storage: State,
) -> None:
    """Different ?limit= values get different cache slots."""
    counter = {"calls": 0}
    original = state_with_storage.recent_alerts_with_ts
    def _wrapped(limit: int = 50):
        counter["calls"] += 1
        return original(limit=limit)
    state_with_storage.recent_alerts_with_ts = _wrapped
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        await c.get("/api/alerts?limit=5")
        await c.get("/api/alerts?limit=5")    # cache hit
        await c.get("/api/alerts?limit=10")   # cache miss — different key
        await c.get("/api/alerts?limit=10")   # cache hit
    # Two distinct cache keys → two underlying calls.
    assert counter["calls"] == 2


@pytest.mark.asyncio
async def test_api_probes_shares_cache_with_alias(
    state_with_storage: State,
) -> None:
    """/api/probes and /api/probes/public share one cache slot — the
    alias is just a renamed entry-point to the same payload, so we
    recompute state.probes() once per TTL window regardless of which
    URL the caller used."""
    counter = {"calls": 0}
    original = state_with_storage.probes
    def _wrapped():
        counter["calls"] += 1
        return original()
    state_with_storage.probes = _wrapped
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r1 = await c.get("/api/probes")
        r2 = await c.get("/api/probes/public")  # alias, same cache key
        r3 = await c.get("/api/probes")
        r4 = await c.get("/api/probes/public")
    assert r1.json() == r2.json() == r3.json() == r4.json()
    # No `details` field on either route — the operator-sensitive variant
    # was retired alongside the /public alias-only split.
    for r in (r1, r2):
        assert all("details" not in p for p in r.json()["probes"])
    # Single cache bucket: state.probes() called once.
    assert counter["calls"] == 1


# ---------------------------------------------------------------------------
# /api/stress_events — envelope profiles
# ---------------------------------------------------------------------------

def _seed_stress_event(state: State, *, now: float) -> None:
    """One closed retry_spike envelope with three blocks inside it.

    The envelope runs [now-600, now-300]; the blocks sit inside that
    range so the aggregate has something to summarize.
    """
    import dataclasses

    from tests.test_storage import _mk_block

    storage = state.storage
    storage.write_alert(
        AlertEvent(rule="retry_spike", severity=Severity.CRITICAL,
                   key="retry_spike", title="t", detail="d"),
        ts=now - 600,
    )
    storage.write_alert(
        AlertEvent(rule="retry_spike", severity=Severity.RECOVERED,
                   key="retry_spike", title="t", detail="d"),
        ts=now - 300,
    )
    for i, (rtp, tx, retried, tps) in enumerate(
        [(70.0, 100, 70, 20_000), (99.0, 900, 891, 90_000), (80.0, 300, 240, 40_000)]
    ):
        b = dataclasses.replace(
            _mk_block(1000 + i, rtp=rtp, tx=tx, retried=retried),
            timestamp_ms=int((now - 550 + i * 60) * 1000),
            tps_effective=tps,
        )
        storage.write_block(b)


@pytest.mark.asyncio
async def test_stress_events_carry_a_profile(state_with_storage: State) -> None:
    """Each envelope says how big it was, so a caller does not need a
    second query to learn anything about the event."""
    import time

    _seed_stress_event(state_with_storage, now=time.time())
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get("/api/stress_events")
    assert r.status_code == 200
    events = r.json()["events"]
    assert len(events) == 1
    profile = events[0]["profile"]
    assert {
        "blocks", "peak_rtp", "avg_rtp", "peak_tps", "avg_tps",
        "total_tx", "total_retried", "total_gas",
    } == set(profile.keys())
    assert profile["blocks"] == 3
    assert profile["peak_rtp"] == 99.0
    assert profile["peak_tps"] == 90_000
    assert profile["total_tx"] == 1300
    assert profile["total_retried"] == 1201


@pytest.mark.asyncio
async def test_stress_events_profile_can_be_switched_off(
    state_with_storage: State,
) -> None:
    """The aggregate is a per-envelope query, so a caller that only
    wants the jump targets can skip it."""
    import time

    _seed_stress_event(state_with_storage, now=time.time())
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get("/api/stress_events?include_profile=false")
    assert r.status_code == 200
    assert "profile" not in r.json()["events"][0]


@pytest.mark.asyncio
async def test_stress_events_profile_and_plain_do_not_share_a_cache_slot(
    state_with_storage: State,
) -> None:
    """Same URL, different `include_profile` — the cache key has to
    carry it or the first caller decides for everyone."""
    import time

    _seed_stress_event(state_with_storage, now=time.time())
    app = build_app(state_with_storage, _minimal_config(), enricher=None, labels=None)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        plain = await c.get("/api/stress_events?include_profile=false")
        rich = await c.get("/api/stress_events")
    assert "profile" not in plain.json()["events"][0]
    assert "profile" in rich.json()["events"][0]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


@pytest.mark.asyncio
async def test_api_version_shape(client: httpx.AsyncClient) -> None:
    r = await client.get("/api/version")
    assert r.status_code == 200
    body = r.json()
    assert {"package", "installed", "latest", "status", "checked_at", "pending_since",
            "packages_url", "enabled"} <= set(body.keys())
    assert body["pending_since"] is None  # nothing pending on a fresh fixture
