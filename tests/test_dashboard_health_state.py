"""Public dashboard health follows alert transitions across the display limit."""

import asyncio
import time

import pytest
from fastapi.testclient import TestClient

from monad_ops import cli
from monad_ops.api.app import build_app
from monad_ops.api.routes import blocks as blocks_api
from monad_ops.collector.probes import ProbeResult
from monad_ops.config import Config, NodeConfig
from monad_ops.rules.events import AlertEvent, Severity
from monad_ops.state import State
from monad_ops.storage import Storage


@pytest.fixture
def storage(tmp_path):
    db = Storage(tmp_path / "state.db")
    yield db
    db.close()


def _client(state):
    cfg = Config(node=NodeConfig(name="fixture"))
    return TestClient(build_app(state, cfg, enricher=None, labels=None))


def _snapshot(client):
    response = client.get("/api/state")
    assert response.status_code == 200
    return response.json()


@pytest.mark.asyncio
async def test_health_restores_and_recovers_probe_outside_bootstrap_tail(storage, monkeypatch):
    monkeypatch.setattr(blocks_api, "_STATE_TTL", 0)
    opened_at = int(time.time()) - 60
    storage.write_alert(AlertEvent(
        "reference_lag", Severity.CRITICAL, "reference_lag:critical",
        "Old reference lag", "Previous-process fixture",
    ), ts=opened_at - 1)
    storage.write_alert(AlertEvent(
        "probe:disk_usage", Severity.WARN, "probe:disk_usage",
        "Probe disk_usage WARN", "Private mount /fixture/private-mount at 91%",
    ), ts=opened_at)
    for i in range(205):
        storage.write_alert(AlertEvent(
            "reorg", Severity.INFO, f"reorg:{i}", f"Divergence {i}", "Fixture divergence",
        ), ts=opened_at + 1)

    state = State(storage=storage)
    assert state.bootstrap_alerts_from_storage(limit=200) == 200
    with _client(state) as client:
        snapshot = _snapshot(client)
        assert [row["title"] for row in snapshot["current_alerts"]] == [
            f"Divergence {i}" for i in range(195, 205)
        ]
        assert snapshot["health_alert"] == {
            "rule": "probe:disk_usage",
            "severity": "warn",
            "code_color": "orange",
            "title": "Probe disk_usage WARN",
            "detail": "Disk usage warning.",
            "ts_ms": opened_at * 1000,
        }
        history = client.get("/api/alerts/history?limit=500")
        assert history.status_code == 200
        assert history.json()["count"] == 207
        assert history.json()["alerts"][-2]["title"] == "Probe disk_usage WARN"

        class RecordingSink:
            async def deliver(self, event):
                await state.add_alert_async(event)

        async def sample(_services):
            return [ProbeResult("disk_usage", "ok", "Disk free", {})]

        async def stop(_delay):
            raise asyncio.CancelledError

        cfg = Config(node=NodeConfig(name="fixture"))
        with monkeypatch.context() as patch:
            patch.setattr(cli, "run_all_probes", sample)
            patch.setattr(cli.asyncio, "sleep", stop)
            with pytest.raises(asyncio.CancelledError):
                await cli._probe_loop(cfg, state, RecordingSink())
        assert _snapshot(client)["health_alert"] is None
        history = client.get("/api/alerts/history?rule=probe:disk_usage").json()["alerts"]
        assert [row["severity"] for row in history] == ["recovered", "warn"]


def test_health_correlates_live_transitions_by_episode(monkeypatch):
    monkeypatch.setattr(blocks_api, "_STATE_TTL", 0)
    state = State()
    with _client(state) as client:
        state.add_alert(AlertEvent(
            "network_layer_signal", Severity.WARN, "network_layer_signal:warn",
            "Network warning", "Fixture warning",
        ))
        for key in ("failing", "dropping"):
            state.add_alert(AlertEvent(
                "enrichment_health", Severity.WARN, f"enrichment_health:{key}",
                key, "Fixture warning",
            ))
        assert _snapshot(client)["health_alert"]["title"] == "dropping"

        state.add_alert(AlertEvent(
            "network_layer_signal", Severity.CRITICAL, "network_layer_signal:critical",
            "Network critical", "Fixture escalation",
        ))
        state.add_alert(AlertEvent(
            "enrichment_health", Severity.RECOVERED, "enrichment_health:dropping",
            "Drops recovered", "Fixture recovery",
        ))
        assert _snapshot(client)["health_alert"]["title"] == "Network critical"

        asyncio.run(state.add_alert_async(AlertEvent(
            "network_layer_signal", Severity.RECOVERED, "network_layer_signal",
            "Network recovered", "Fixture recovery",
        )))
        for i in range(205):
            state.add_alert(AlertEvent(
                "reorg", Severity.INFO, f"reorg:{i}", f"Divergence {i}", "Fixture divergence",
            ))
        snapshot = _snapshot(client)
        assert snapshot["health_alert"]["title"] == "failing"
        assert all(row["severity"] == "info" for row in snapshot["current_alerts"])

        state.add_alert(AlertEvent(
            "enrichment_health", Severity.RECOVERED, "enrichment_health:failing",
            "Failures recovered", "Fixture recovery",
        ))
        assert _snapshot(client)["health_alert"] is None


def test_health_ignores_historical_restart_and_expired_alerts(storage):
    now = int(time.time())
    records = (
        ("waltrace_flood", Severity.CRITICAL, "waltrace_flood:critical", 86_405),
        ("reorg", Severity.WARN, "reorg:1", 7_205),
        ("process_restart", Severity.WARN, "process_restart:rpc", 30),
        ("maintenance", Severity.WARN, "maintenance:closed:1", 20),
    )
    for rule, severity, key, age in records:
        storage.write_alert(AlertEvent(rule, severity, key, rule, "Fixture alert"), ts=now - age)
    state = State(storage=storage)
    state.bootstrap_alerts_from_storage(limit=200)
    state.set_probes([ProbeResult("services", "ok", "Services active", {})])

    with _client(state) as client:
        snapshot = _snapshot(client)
        assert snapshot["health_alert"] is None
        assert [row["rule"] for row in snapshot["current_alerts"]] == [
            rule for rule, *_ in records
        ]
        history = client.get("/api/alerts/history?limit=10")
        assert history.status_code == 200
        assert [r["key"] for r in reversed(history.json()["alerts"])] == [
            key for _, _, key, _ in records
        ]
