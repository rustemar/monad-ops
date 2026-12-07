"""Verify the stored alert episode through the runtime bootstrap and history API."""

import time

import pytest
from fastapi.testclient import TestClient

from monad_ops.api import build_app
from monad_ops.cli import _build_network_signal_rule, _wrap_sink
from monad_ops.config import Config, NodeConfig
from monad_ops.parser import ConsensusEvent, ConsensusEventKind
from monad_ops.rules.events import AlertEvent, Severity
from monad_ops.state import State
from monad_ops.storage import Storage

NET = "network_layer_signal"


class ReceivingSink:
    def __init__(self) -> None:
        self.alerts: list[AlertEvent] = []

    async def deliver(self, event: AlertEvent) -> None:
        self.alerts.append(event)


@pytest.mark.asyncio
@pytest.mark.parametrize("severity", [Severity.WARN, Severity.CRITICAL])
async def test_open_episode_recovers_once_after_a_complete_live_window(tmp_path, severity):
    config = Config(node=NodeConfig(name="fixture"))
    cfg = config.rules.network_layer_signal
    cfg.window_sec = 10
    cfg.warn_count = 3
    cfg.critical_count = 6
    cfg.warn_disarm_count = 2
    cfg.critical_disarm_count = 3
    cfg.recovery_confirm_sec = 20
    start = int(time.time())
    store = Storage(tmp_path / "monitor.db")
    store.write_alert(AlertEvent(NET, severity, f"{NET}:{severity.value}", "Open", "Burst"),
                      ts=start - 3)
    state = State(storage=store)
    state.bootstrap_alerts_from_storage(200)
    received = ReceivingSink()
    sink, _ = _wrap_sink(received, store, state)
    rule = _build_network_signal_rule(config, store)
    client = TestClient(build_app(state, config, enricher=None, labels=None))

    def sample(offset, network=False):
        now = start + offset
        kind = (ConsensusEventKind.NETWORK_SESSION_TIMEOUT if network
                else ConsensusEventKind.LOCAL_TIMEOUT)
        ev = ConsensusEvent(kind, round=1, epoch=None, ts_ms=now * 1000)
        rule.observe_journal(ev.ts_ms, now)
        assert rule.on_event(ev, now_sec=now) is None

    # Pressure is sustained after restart and must not reopen an existing episode.
    for offset in range(10):
        sample(offset, network=offset % 2 == 0)
    assert rule.on_tick(now_sec=start + 99) is None  # No observations during a stall.
    rule.journal_gap()
    for offset in range(100, 129):
        sample(offset)
        if offset % 5 == 0:
            assert rule.on_tick(now_sec=start + offset) is None
    assert rule.on_tick(now_sec=start + 150) is None
    sample(129)
    assert rule.on_tick(now_sec=start + 129) is None
    sample(130)
    event = rule.on_tick(now_sec=start + 130)
    assert event is not None and event.severity is Severity.RECOVERED
    await sink.deliver(event)
    payload = client.get("/api/alerts/history").json()
    assert [row["severity"] for row in payload["alerts"]] == ["recovered", severity.value]
    assert [a.severity for a in received.alerts] == [Severity.RECOVERED]
    restarted = _build_network_signal_rule(config, store)
    restarted.observe_journal((start + 130) * 1000, start + 130)
    restarted.observe_journal((start + 300) * 1000, start + 300)
    assert restarted.on_tick(now_sec=start + 300) is None


def test_restart_allows_warn_to_escalate_when_critical_is_observed(tmp_path):
    store = Storage(tmp_path / "monitor.db")
    store.write_alert(AlertEvent(NET, Severity.WARN, f"{NET}:warn", "Open", "Burst"))
    config = Config(node=NodeConfig(name="fixture"))
    rule = _build_network_signal_rule(config, store)
    critical_count = config.rules.network_layer_signal.critical_count
    for n in range(critical_count):
        event = ConsensusEvent(ConsensusEventKind.NETWORK_SESSION_TIMEOUT, round=n, epoch=None,
                               ts_ms=1000 * (100 + n))
        rule.observe_journal(event.ts_ms, 100 + n)
        out = rule.on_event(event, now_sec=100 + n)
        if n < critical_count - 1:
            assert out is None
    assert out is not None and out.severity is Severity.CRITICAL


def test_stale_and_future_records_do_not_confirm_recovery(tmp_path):
    config = Config(node=NodeConfig(name="fixture"))
    store = Storage(tmp_path / "monitor.db")
    store.write_alert(AlertEvent(NET, Severity.WARN, f"{NET}:warn", "Open", "Burst"))
    rule = _build_network_signal_rule(config, store)
    for ts in (1000, 1300, 1900, 20000):
        rule.observe_journal(ts * 1000, now_sec=10000)
        assert rule.on_tick(now_sec=10000) is None
    rule.observe_journal(10000 * 1000, now_sec=10000)
    assert rule.on_tick(now_sec=10000) is None


def test_restore_uses_insert_order_when_the_wall_clock_moves_back(tmp_path):
    now = time.time()
    store = Storage(tmp_path / "monitor.db")
    store.write_alert(AlertEvent(NET, Severity.WARN, f"{NET}:warn", "Open", "Burst"),
                      ts=now - 30)
    store.write_alert(AlertEvent(NET, Severity.RECOVERED, NET, "Closed", "Quiet"),
                      ts=now + 5)
    assert store.latest_alert_transition(NET) == "recovered"
