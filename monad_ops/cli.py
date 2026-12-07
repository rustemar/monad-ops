"""monad-ops CLI entry point.

    monad-ops run       — start the live collector loop (+ dashboard HTTP server)
    monad-ops ping      — send a test message to the configured alert channel
    monad-ops replay    — parse the last N minutes of journal as a dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
import time
from datetime import UTC
from pathlib import Path

import structlog
import uvicorn

from monad_ops.alerts import DedupingSink, StdoutSink, TelegramSink
from monad_ops.alerts.sink import AlertSink, MaintenanceGate
from monad_ops.api import build_app
from monad_ops.collector.bft_journal import tail_consensus_events
from monad_ops.collector.epoch_probe import (
    find_current_epoch_first_seq,
    probe_epoch,
    scan_epoch_history,
)
from monad_ops.collector.journal import TailError, tail_execution_blocks
from monad_ops.collector.probes import run_all_probes
from monad_ops.collector.process_restart import poll_invocations
from monad_ops.collector.reference_rpc import fetch_reference_block, reference_poll_interval_sec
from monad_ops.collector.validator_set import ValidatorSetSnapshot, fetch_validator_set
from monad_ops.collector.version import fetch_version_status
from monad_ops.config import Config, load_config
from monad_ops.enricher import EnrichmentWorker, ReceiptsClient
from monad_ops.labels import ContractLabels
from monad_ops.parser import (
    AssertionEvent,
    ConsensusEvent,
    ConsensusEventKind,
    DualRoot,
    ExecBlock,
)
from monad_ops.reorg_capture import (
    CaptureRequest,
    capture_reorg_journal,
    find_artifact,
    journal_dir_for,
)
from monad_ops.replay_export import assemble_window_data, render_static_html
from monad_ops.rules import (
    AlertEvent,
    AssertionRule,
    BlockProcessingSlowdownRule,
    DualWriteRule,
    EnrichmentHealthRule,
    NetworkLayerSignalRule,
    ProcessRestartRule,
    ReferenceLagRule,
    ReorgRule,
    RetrySpikeRule,
    ServiceFailureRule,
    Severity,
    StallRule,
    VersionRule,
    WaltraceFloodRule,
)
from monad_ops.rules.probe_alerts import ProbeAlertRule, open_probe_envelopes
from monad_ops.state import State
from monad_ops.storage import Storage
from monad_ops.waltrace_capture import capture_waltrace_evidence, waltrace_dir_for

log = structlog.stdlib.get_logger()


def _build_sink(config: Config) -> AlertSink:
    tg_cfg = config.alerts.telegram
    # Treat both "no [alerts.telegram] section" and "section present but
    # bot_token blank" as not-configured. Out-of-the-box config.toml ships
    # with an empty token so a fresh operator gets a working dashboard
    # without having to register a bot first.
    if tg_cfg is None or not tg_cfg.bot_token:
        log.warning("telegram.not_configured", falling_back="stdout")
        inner: AlertSink = StdoutSink()
    else:
        from monad_ops.rules.events import Severity
        drop = frozenset(
            Severity(s) for s in tg_cfg.drop_severities
            if s in {sev.value for sev in Severity}
        )
        inner = TelegramSink(
            bot_token=tg_cfg.bot_token,
            chat_id=tg_cfg.chat_id,
            topic_id=tg_cfg.topic_id,
            source_tag=tg_cfg.source_tag,
            drop_severities=drop,
        )
    return DedupingSink(inner, cooldown_sec=config.rules.dedup.cooldown_sec)


class _RecordingSink:
    """Wraps a sink and records every delivered event into shared State."""

    def __init__(self, inner: AlertSink, state: State, gate: MaintenanceGate | None = None) -> None:
        self._inner = inner
        self._state = state
        self._gate = gate

    async def deliver(self, event: AlertEvent) -> None:
        ts = await self._state.add_alert_async(event)
        if self._gate is not None:
            # The row's own stamp decides whether it belongs to the window.
            await self._gate.deliver(event, ts)
        else:
            await self._inner.deliver(event)


def _wrap_sink(
    base: AlertSink, storage: Storage | None, state: State
) -> tuple[AlertSink, MaintenanceGate | None]:
    """Recording outside, maintenance gate inside: the history keeps every
    event, the gate only decides whether Telegram hears about it now."""
    if storage is None:
        return _RecordingSink(base, state), None
    gate = MaintenanceGate(base, storage, record=state.add_alert_async)
    return _RecordingSink(gate, state, gate=gate), gate


async def _collector_loop(
    config: Config,
    sink: AlertSink,
    state: State,
    enricher: EnrichmentWorker | None = None,
    journal_capture_dir: Path | None = None,
) -> None:
    stall = StallRule(
        warn_after_sec=config.rules.stall.warn_after_sec,
        critical_after_sec=config.rules.stall.critical_after_sec,
    )
    retry = RetrySpikeRule(
        window=config.rules.retry_spike.window,
        warn_pct=config.rules.retry_spike.warn_pct,
        critical_pct=config.rules.retry_spike.critical_pct,
        min_window_tx_avg=config.rules.retry_spike.min_window_tx_avg,
    )
    bps = BlockProcessingSlowdownRule(
        window=config.rules.block_processing_slowdown.window,
        warn_us=config.rules.block_processing_slowdown.warn_us,
        critical_us=config.rules.block_processing_slowdown.critical_us,
    )
    assertion = AssertionRule()
    dual_write = DualWriteRule(
        enabled=config.rules.dual_write.enabled,
        warn_after_blocks=config.rules.dual_write.warn_after_blocks,
        recovery_confirm_blocks=config.rules.dual_write.recovery_confirm_blocks,
    )
    reorg = ReorgRule(
        cluster_window_sec=config.rules.reorg.cluster_window_sec,
        cluster_threshold=config.rules.reorg.cluster_threshold,
    )
    # Rule is observable from the API layer for the integrity panel
    # (reorg_count + last-reorg details) even when it has fired zero
    # events — "0 reorgs over N blocks" is itself the signal we want
    # to display.
    state.attach_reorg_rule(reorg)
    # Bootstrap the counter from sqlite so restart-induced reset doesn't
    # under-report. See rules/reorg.py ReorgRule.bootstrap() docstring.
    if state.storage is not None:
        count, last = state.storage.load_reorg_history()
        # Rehydrate the cluster-detection window so a restart mid-cluster
        # doesn't reset severity tiering back to WARN. Always loaded
        # (even when count==0) so the rule sees the same view as the
        # storage layer regardless of restart timing.
        cutoff = time.time() - config.rules.reorg.cluster_window_sec
        recent_ts = state.storage.list_reorg_timestamps_since(cutoff)
        if count > 0 or recent_ts:
            # Alert detail format produced by _make_event is:
            #   "Block #NNN id changed: 0xAAAA…BBBB → 0xCCCC…DDDD. …"
            # We extract the short-form IDs — the full 64-hex pre-image
            # is only available on the *new* id via block_record, and
            # the UI renders short anyway, so preserving truncation is
            # good enough for the integrity panel.
            bn = last_old = last_new = None
            last_ts_ms = None
            if last is not None:
                import re as _re
                m = _re.match(
                    # Tolerates both pre-2026-05-03 alerts ("id changed")
                    # and the post-reframe format ("exec-layer id changed").
                    r"Block #(\d+) (?:exec-layer )?id changed: (\S+) → (\S+)\.",
                    last.detail,
                )
                if m:
                    bn = int(m.group(1))
                    last_old = m.group(2)
                    last_new = m.group(3)
                last_ts_ms = int(last.ts * 1000)
            reorg.bootstrap(
                count=count,
                last_block_number=bn,
                last_old_id=last_old,
                last_new_id=last_new,
                last_ts_ms=last_ts_ms,
                recent_ts_seconds=recent_ts,
            )
            log.info("reorg.bootstrap", count=count, last_block=bn,
                     recent_in_cluster_window=len(recent_ts))

    async def tick_task() -> None:
        while True:
            await asyncio.sleep(1)
            ev = stall.on_tick()
            if ev is not None:
                try:
                    await sink.deliver(ev)
                except Exception as e:  # noqa: BLE001 — a sink hiccup must not stop stall detection
                    log.warning("stall.deliver_failed", exc=str(e))

    tick_handle = asyncio.create_task(tick_task())

    try:
        async for item in tail_execution_blocks(
            idle_timeout_sec=config.tailer.idle_timeout_sec,
            max_respawns=config.tailer.max_respawns,
            respawn_window_sec=config.tailer.respawn_window_sec,
        ):
            if isinstance(item, TailError):
                if item.graceful:
                    # Signal-initiated shutdown (our own restart / systemd
                    # stop). Log it but do not alert — firing CRITICAL on
                    # every deploy pollutes the alert history and, post
                    # public launch, would read as a node incident to
                    # dashboard viewers.
                    log.info("tailer.graceful_exit", detail=item.message)
                else:
                    log.error("tailer.exit", detail=item.message)
                    await sink.deliver(
                        AlertEvent(
                            rule="monitor",
                            severity=Severity.CRITICAL,
                            key="monitor:tailer-dead",
                            title="monad-ops tailer exited",
                            detail=item.message,
                        )
                    )
                return

            if isinstance(item, AssertionEvent):
                log.warning("assertion.detected", kind=item.kind.value,
                            key=item.key, location=item.location)
                await sink.deliver(assertion.on_event(item))
                continue

            if isinstance(item, DualRoot):
                dual_write.on_dual_root(item)
                continue

            block: ExecBlock = item
            await state.add_block_async(block)
            log.debug("block", n=block.block_number, tx=block.tx_count,
                      rt=block.retried, rtp=block.retry_pct)
            if enricher is not None and block.tx_count > 0:
                enricher.submit(block.block_number)

            stall_ev = stall.on_block(block)
            retry_ev = retry.on_block(block)
            reorg_ev = reorg.on_block(block)
            bps_ev = bps.on_block(block)
            dual_ev = dual_write.on_block(block)
            for ev in _filter_none([stall_ev, retry_ev, reorg_ev, bps_ev, dual_ev]):
                await sink.deliver(ev)
            # Schedule a deferred journal snapshot whenever the reorg
            # rule fires. Fire-and-forget: the capture coroutine sleeps
            # past the post-event window before pulling journal lines,
            # so the main collector loop is never blocked on it. Errors
            # inside the task are caught + logged by the coroutine itself
            # and never propagate out.
            if reorg_ev is not None and journal_capture_dir is not None:
                asyncio.create_task(
                    capture_reorg_journal(
                        CaptureRequest(
                            block_number=block.block_number,
                            block_ts_ms=block.timestamp_ms,
                        ),
                        journal_capture_dir,
                    ),
                    name=f"reorg_capture:{block.block_number}",
                )
    finally:
        tick_handle.cancel()


def _filter_none(items):
    return [it for it in items if it is not None]


def _build_runtime_state(config: Config) -> tuple[Storage | None, State]:
    storage: Storage | None = None
    if config.persistence.enabled:
        storage = Storage(config.persistence.path)
        log.info("persistence.ready", path=config.persistence.path,
                 blocks_on_disk=storage.block_count())
    state = State(storage=storage)
    if storage is not None:
        loaded = state.bootstrap_from_storage(limit=config.persistence.bootstrap_blocks)
        if loaded:
            log.info("bootstrap.loaded", blocks=loaded)
        # Hydrate the recent-alerts buffer so the dashboard panel keeps
        # showing events through a restart. Limit matches the in-memory
        # buffer size (200) — anything older isn't retained anyway.
        alerts_loaded = state.bootstrap_alerts_from_storage(limit=200)
        if alerts_loaded:
            log.info("bootstrap.alerts_loaded", alerts=alerts_loaded)
        # Rehydrate the bft consensus rollup so validator_timeout_pct_5m
        # snaps to the right number on restart instead of starting cold.
        # 360 = the in-memory deque cap (6 hours).
        bft_loaded = state.bootstrap_bft_from_storage(limit=360)
        if bft_loaded:
            log.info("bootstrap.bft_loaded", minutes=bft_loaded)
        # Carry forward the previous run's empirically-learned epoch
        # length so the progress bar isn't blank for the ~minute it
        # takes the journal backfill to seed `_epochs`. The fresh
        # bracketed observation (when it arrives) overrides the carried
        # value silently.
        state.bootstrap_carried_epoch_length()
    return storage, state


def _build_enrichment(
    config: Config, storage: Storage | None
) -> tuple[EnrichmentWorker | None, ReceiptsClient | None]:
    enricher: EnrichmentWorker | None = None
    receipts_client: ReceiptsClient | None = None
    if config.enrichment.enabled and storage is not None:
        receipts_client = ReceiptsClient(
            rpc_url=config.node.rpc_url,
            timeout_sec=config.enrichment.rpc_timeout_sec,
        )
        enricher = EnrichmentWorker(
            client=receipts_client,
            storage=storage,
            queue_size=config.enrichment.queue_size,
        )
        log.info("enricher.ready",
                 rpc=config.node.rpc_url,
                 queue=config.enrichment.queue_size,
                 tx_rows_on_disk=storage.tx_enrichment_count())
    return enricher, receipts_client


def _build_network_signal_rule(
    config: Config, storage: Storage | None,
) -> NetworkLayerSignalRule:
    cfg = config.rules.network_layer_signal
    rule = NetworkLayerSignalRule(
        window_sec=cfg.window_sec,
        warn_count=cfg.warn_count,
        critical_count=cfg.critical_count,
        warn_min_unique_peers=cfg.warn_min_unique_peers,
        critical_min_unique_peers=cfg.critical_min_unique_peers,
        warn_disarm_count=cfg.warn_disarm_count,
        critical_disarm_count=cfg.critical_disarm_count,
        recovery_confirm_sec=cfg.recovery_confirm_sec,
    )
    if storage is not None:
        rule.restore_episode(
            storage.latest_alert_transition("network_layer_signal"),
            journal_max_lag_sec=config.tailer.idle_timeout_sec,
        )
    return rule


def _build_http_server(
    args: argparse.Namespace, config: Config, state: State,
    enricher: EnrichmentWorker | None,
) -> tuple[uvicorn.Server, Path | None]:
    labels = ContractLabels.load(config.labels.path)
    # Reorg-trace journal artifacts live next to the sqlite DB so the
    # whole on-disk state shares one parent directory. The collector
    # loop writes them on every reorg fire; the API layer reads them
    # via the same helper to advertise + serve downloads.
    journal_capture_dir = (
        journal_dir_for(config.persistence.path)
        if config.persistence.enabled else None
    )
    app = build_app(
        state, config, enricher=enricher, labels=labels,
        journal_capture_dir=journal_capture_dir,
    )
    server = uvicorn.Server(uvicorn.Config(
        app,
        host=args.host,
        port=args.port,
        log_level="warning",
        access_log=False,
        loop="asyncio",
    ))
    return server, journal_capture_dir


async def _probe_loop(config: Config, state: State, sink: AlertSink) -> None:
    rule = ProbeAlertRule(open_probe_envelopes(state.recent_alerts(limit=1000)))
    # Run probes immediately, then every 60s.
    while True:
        try:
            results = await run_all_probes(config.node.services)
            state.set_probes(results)
            for ev in rule.evaluate(results):
                await sink.deliver(ev)
        except Exception as e:  # noqa: BLE001
            log.error("probe_loop.error", exc=str(e))
        await asyncio.sleep(60)


async def _poll_validator_set(config: Config, state: State) -> None:
    cfg = config.validator_set
    try:
        snapshot = await fetch_validator_set(
            rpc_url=config.node.rpc_url, timeout_sec=cfg.timeout_sec, validator_id=cfg.validator_id,
        )
    except Exception as e:  # noqa: BLE001
        log.error("validator_set.error", exc=str(e))
        snapshot = ValidatorSetSnapshot.unknown("validator set unavailable",
                                                validator_id=cfg.validator_id)
    state.set_validator_set(snapshot)
    log.debug(
        "validator_set.tick",
        epoch=snapshot.epoch,
        consensus_count=snapshot.consensus_count,
        execution_count=snapshot.execution_count,
        status=snapshot.status,
        error=snapshot.error,
    )


async def _retention_loop(config: Config, storage: Storage) -> None:
    # Daily prune of historical rows older than keep_days. Fire-and-
    # forget: failures log and retry next tick, never fatal. Runs in
    # a worker thread so a large DELETE on a million rows doesn't
    # stall the event loop.
    keep_days = int(config.retention.keep_days)
    interval_sec = max(3600, int(config.retention.interval_hours) * 3600)
    log.info("retention.ready", keep_days=keep_days, interval_sec=interval_sec)
    # Sleep a little on startup so bootstrap/first metrics settle
    # before we start doing DB-heavy background writes.
    await asyncio.sleep(60)
    while True:
        try:
            deleted = await asyncio.to_thread(
                storage.prune_older_than, keep_days=keep_days
            )
            log.info("retention.prune", **deleted)
        except Exception as e:  # noqa: BLE001
            log.error("retention.error", exc=str(e))
        await asyncio.sleep(interval_sec)


async def _bft_flush_loop(state: State, storage: Storage | None) -> None:
    """Drain bft pending writes to storage on a 1-second cadence.

    Decouples storage write rate from event rate. Pre-iter-20 we
    wrote once per consensus event (~5 writes/sec at testnet
    cadence on top of the existing 2.5/sec block writes). After
    iter-20 we coalesce into one BEGIN-IMMEDIATE transaction per
    flush tick — an order of magnitude fewer lock acquires, which
    leaves space for the contract_hour_loop's 60-second
    rebuild-from-JOIN to grab the writer without a queue forming
    behind it. Diagnosed against the 2026-04-23 20:29 UTC stall-
    rule false positive (one 10s tailer freeze, see memory
    ``project_stall_fp_pattern.md``).
    """
    FLUSH_INTERVAL_SEC = 1.0
    while True:
        await asyncio.sleep(FLUSH_INTERVAL_SEC)
        try:
            closed, base_fees, in_progress = state.drain_bft_pending()
            # State also queues samples in memory-only mode. Discard them each tick.
            if storage is None:
                continue
            minutes_to_flush = list(closed)
            if in_progress is not None:
                minutes_to_flush.append(in_progress)
            if minutes_to_flush or base_fees:
                await asyncio.to_thread(
                    storage.bulk_write_bft,
                    minutes_to_flush, base_fees,
                )
        except Exception as e:  # noqa: BLE001
            log.error("bft_flush.error", exc=str(e))


async def _cmd_run(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    storage, state = _build_runtime_state(config)
    sink, gate = _wrap_sink(_build_sink(config), storage, state)

    enricher, receipts_client = _build_enrichment(config, storage)

    server, journal_capture_dir = _build_http_server(args, config, state, enricher)

    log.info("starting", node=config.node.name, rpc=config.node.rpc_url,
             http=f"{args.host}:{args.port}")

    async def reference_loop():
        # Periodic probe of an external reference RPC so the dashboard
        # can show "is my node lagging or is the whole network halted?".
        # Empty url disables the probe entirely (snapshot() returns None
        # fields and the UI shows "— unreachable" — same as the
        # fail-closed state, by design).
        url = config.node.reference_rpc_url
        interval = reference_poll_interval_sec(config.node.reference_poll_sec)
        lag_rule = ReferenceLagRule(
            warn_blocks=config.rules.reference_lag.warn_blocks,
            critical_blocks=config.rules.reference_lag.critical_blocks,
            window=config.rules.reference_lag.window,
        )
        from dataclasses import replace
        local_rpc_url = config.node.rpc_url
        while True:
            try:
                # Poll both in parallel so the two samples are as close
                # in wall-clock time as possible (same reason we record
                # local_at_sample — staleness bias).
                sample, local_sample = await asyncio.gather(
                    fetch_reference_block(url),
                    fetch_reference_block(local_rpc_url),
                )
                # Use the LIVE RPC number as local tip, not
                # `state.snapshot().last_block`. On 2026-04-20 the
                # state-based source produced 5 false criticals during
                # event-loop freezes: our collector's state.last_block
                # fell behind by hundreds of blocks while the node RPC
                # was still returning the live tip. Asking the node
                # directly is the physical truth; state is a derived
                # view that lags under load.
                local_at_sample = local_sample.block_number
                sample = replace(sample, local_at_sample=local_at_sample)
                # Only overwrite the UI-visible reference state when both
                # probes succeeded. A single transient timeout used to
                # blank out the "reference" card for 15 seconds until the
                # next poll — jarring during a demo. Keeping the last
                # known sample means the UI stays steady; viewers get
                # fresh data on the next successful tick.
                if sample.error is None and local_sample.error is None:
                    state.set_reference(sample)
                # If either probe failed we treat it as reference_error
                # so the rule soft-ignores the sample (see ReferenceLagRule).
                probe_error = sample.error or local_sample.error
                ev = lag_rule.on_sample(
                    reference_block=sample.block_number,
                    local_block=local_at_sample,
                    reference_error=probe_error,
                )
                if ev is not None:
                    await sink.deliver(ev)
            except Exception as e:  # noqa: BLE001
                # fetch_reference_block swallows its own errors into the
                # sample.error field — anything reaching here is a bug.
                log.error("reference_loop.error", exc=str(e))
            await asyncio.sleep(interval)

    async def planner_stats_loop():
        # Daily bounded ANALYZE so the query planner's row estimates keep
        # up with a database that only ever grows. Own connection, worker
        # thread, failure-safe.
        await asyncio.sleep(120)
        while True:
            try:
                est = await asyncio.to_thread(storage.refresh_planner_stats)
                log.info("planner_stats.refreshed", **est)
            except Exception as e:  # noqa: BLE001
                log.error("planner_stats.error", exc=str(e))
            await asyncio.sleep(86400)

    nls = _build_network_signal_rule(config, storage)
    process_restart_rule = ProcessRestartRule()
    service_failure_rule = ServiceFailureRule()

    waltrace_rule = WaltraceFloodRule(
        window_sec=config.rules.waltrace_flood.window_sec,
        warn_count=config.rules.waltrace_flood.warn_count,
        critical_after_sec=config.rules.waltrace_flood.critical_after_sec,
    )
    waltrace_capture_dir = (
        waltrace_dir_for(config.persistence.path)
        if config.persistence.enabled and config.rules.waltrace_flood.capture
        else None
    )

    async def _deliver_waltrace(ev: AlertEvent) -> None:
        """Deliver a waltrace alert; on arm, snapshot the evidence first
        as a fire-and-forget task. The arm event is CLEAR→WARN only, so
        this naturally captures once per envelope. Capture immediacy
        matters: the 0-byte chunk that pins the death time is deleted
        by the hourly monad-cruft cleanup once it ages past 5 h."""
        if ev.severity is Severity.WARN and waltrace_capture_dir is not None:
            first_ts = waltrace_rule.first_error_ts
            if first_ts is not None:
                asyncio.create_task(
                    capture_waltrace_evidence(
                        first_ts,
                        waltrace_capture_dir,
                        wal_dir=config.rules.waltrace_flood.wal_dir,
                    ),
                    name=f"waltrace_capture:{int(first_ts)}",
                )
        await sink.deliver(ev)

    async def process_restart_loop():
        """Periodic poll of systemd unit state for tracked services.

        One sample feeds two rules. ``process_restart`` answers "did it
        restart" (WARN, either cause); ``service_failure`` answers "did
        it fall over" (CRITICAL, crash or down). Bootstrap is silent for
        the restart rule and for the crash counter — otherwise our own
        startup would page on every service — but a unit already in
        ``failed`` state fires on the first sample, because that is a
        node that is down right now. Service list shared with
        ``probe_services``.
        """
        services = config.node.services
        interval = max(15, int(config.rules.process_restart.poll_interval_sec))
        while True:
            try:
                snapshots = await poll_invocations(services)
                for snap in snapshots:
                    for ev in (
                        process_restart_rule.on_snapshot(snap),
                        service_failure_rule.on_snapshot(snap),
                    ):
                        if ev is not None:
                            await sink.deliver(ev)
            except Exception as e:  # noqa: BLE001
                # Belt-and-suspenders. The collector swallows its own
                # subprocess errors; anything reaching here is a bug.
                # Log and keep polling — never let this loop die.
                log.error("process_restart_loop.error", exc=str(e))
            await asyncio.sleep(interval)

    async def enrichment_health_loop():
        """Sample the enrichment worker's counters and evaluate the rule.

        Only started when the enricher exists, so no disabled-path guard
        is needed here. Counters are in-process and cumulative; the rule
        does its own delta arithmetic and stays silent on the first
        sample while it takes a baseline.
        """
        rule = EnrichmentHealthRule(
            warn_fail_pct=config.rules.enrichment_health.warn_fail_pct,
            disarm_fail_pct=config.rules.enrichment_health.disarm_fail_pct,
            min_window_attempts=config.rules.enrichment_health.min_window_attempts,
            window=config.rules.enrichment_health.window,
            recovery_confirm_samples=(
                config.rules.enrichment_health.recovery_confirm_samples
            ),
        )
        interval = max(15, int(config.rules.enrichment_health.poll_interval_sec))
        while True:
            await asyncio.sleep(interval)
            try:
                stats = enricher.stats
                events = rule.on_sample(
                    attempts=stats["attempts"],
                    failed=stats["failed"],
                    dropped=stats["dropped"],
                    queue_size=stats["queue_size"],
                )
                # Publish before delivering: the tile should already show
                # the degraded state by the time the alert lands.
                state.set_enrichment_health(rule.health)
                for ev in events:
                    await sink.deliver(ev)
            except Exception as e:  # noqa: BLE001
                # Reading in-memory counters cannot fail; anything here is
                # a bug. Log and keep sampling — never let this loop die.
                log.error("enrichment_health_loop.error", exc=str(e))

    async def consensus_loop():
        """Tail monad-bft for round advances + local timeouts.

        Independent of ``_collector_loop`` — a journald hiccup on bft
        must not starve the execution-block reader, and vice versa.

        Tailer exits are handled the same way the execution side does:
        graceful (signal-initiated, e.g. our restart) logs and returns;
        non-graceful fires a CRITICAL alert so an operator notices that
        validator_timeout_pct will silently flatline at zero.

        Per-event work is purely in-memory (no awaits beyond the
        async-iterator yield); persistence batches into bft_flush_loop
        below to avoid contending on Storage._lock at event rate.
        """
        async for item in tail_consensus_events(
            idle_timeout_sec=config.tailer.idle_timeout_sec,
            max_respawns=config.tailer.max_respawns,
            respawn_window_sec=config.tailer.respawn_window_sec,
            on_gap=nls.journal_gap,
        ):
            if isinstance(item, TailError):
                nls.journal_gap()
                if item.graceful:
                    log.info("consensus_tailer.graceful_exit", detail=item.message)
                else:
                    log.error("consensus_tailer.exit", detail=item.message)
                    await sink.deliver(AlertEvent(
                        rule="monitor",
                        severity=Severity.CRITICAL,
                        key="monitor:bft-tailer-dead",
                        title="monad-ops bft tailer exited",
                        detail=item.message,
                    ))
                return
            assert isinstance(item, ConsensusEvent)
            # Waltrace spam bypasses the per-minute state tally: during
            # a flood it arrives at ~250/sec and would only churn the
            # state lock without contributing to any rollup counter.
            if item.kind is ConsensusEventKind.WALTRACE_STOPPED:
                wt_ev = waltrace_rule.on_event(item)
                if wt_ev is not None:
                    await _deliver_waltrace(wt_ev)
                continue
            await state.add_consensus_event_async(item)
            now_sec = time.time()
            nls.observe_journal(item.ts_ms, now_sec)
            ev = nls.on_event(item, now_sec=now_sec)
            if ev is not None:
                await sink.deliver(ev)

    async def network_signal_tick_loop():
        """Periodic re-evaluation of the window-based bft rules so they
        de-arm naturally as events fall out of the rolling window —
        without waiting for a fresh event. For the waltrace rule the
        tick also drives the WARN→CRITICAL escalation clock (after a
        restart no fresh lines arrive at all)."""
        while True:
            await asyncio.sleep(5)
            ev = nls.on_tick()
            if ev is not None:
                await sink.deliver(ev)
            wt_ev = waltrace_rule.on_tick()
            if wt_ev is not None:
                await _deliver_waltrace(wt_ev)

    async def epoch_backfill_task():
        # Fire-and-forget: scan 24h of monad-bft journal and seed the
        # tracker with closed epoch spans. Without this, the dashboard
        # shows "epoch length unknown" for ~5 hours (until the first
        # live rollover). Runs in parallel with epoch_loop, not in
        # series — the scan's 600s limit must not delay the live probe
        # that gives the dashboard its current-epoch number.
        try:
            history = await scan_epoch_history()
            incomplete_tail = state.observe_epoch_history(
                history.observations, complete=history.status == "completed",
            )
            emit = log.info if history.status == "completed" else log.warning
            emit(
                "epoch.backfill", status=history.status,
                observations=len(history.observations),
                elapsed_sec=round(history.elapsed_sec, 3),
                unit=history.unit, since=history.since,
                timeout_sec=history.timeout_sec,
                returncode=history.returncode, error=history.error,
                incomplete_tail_epoch=incomplete_tail,
            )
        except Exception as e:  # noqa: BLE001
            log.warning("epoch.backfill_failed", exc=str(e))

    async def epoch_loop():
        # Light sidecar. Scans the last 30s of monad-bft every 15s for
        # the latest (block_seq_num, block_epoch) tuple. Each successful
        # reading feeds State.observe_epoch which accretes epoch spans
        # and lets snapshot() compute progress. Failures are soft — the
        # dashboard shows "—" until the next round.
        # Kick the backfill in a detached task so the live probe can
        # start filling in the current-epoch number immediately.
        asyncio.create_task(epoch_backfill_task(), name="epoch_backfill")
        await asyncio.sleep(2)
        # When the saved position belongs to another epoch, try the recent
        # journal for an earlier observation while the 24h backfill runs.
        first_probe_resolved = False
        while True:
            try:
                sample = await probe_epoch()
                if sample.error is None:
                    state.observe_epoch(sample.epoch, sample.seq_num)
                    if not first_probe_resolved:
                        first_probe_resolved = True
                        if state._carried_current_epoch != sample.epoch:
                            asyncio.create_task(
                                _fast_first_seq_seed(sample.epoch),
                                name="epoch_fast_seed",
                            )
                else:
                    log.debug("epoch_probe.skip", err=sample.error)
            except Exception as e:  # noqa: BLE001
                log.error("epoch_loop.error", exc=str(e))
            await asyncio.sleep(15)

    async def _fast_first_seq_seed(target_epoch: int) -> None:
        try:
            seq = await find_current_epoch_first_seq(target_epoch)
        except Exception as e:  # noqa: BLE001
            log.warning("epoch.fast_seed_failed", exc=str(e))
            return
        if seq is None:
            log.info("epoch.fast_seed_unavailable", target_epoch=target_epoch)
            return
        state.observe_epoch(target_epoch, seq)
        log.info("epoch.fast_seed", target_epoch=target_epoch, first_seq=seq)

    async def warm_sampled_windows():
        # Background pre-warm for the chart endpoint. Visitors who land
        # with the default 12h window otherwise pay the cold-SQL cost on
        # first fetch (~8s on a 24h bin + JOIN). We keep the popular
        # windows warm in the server-side cache so the first Cloudflare-
        # level hit returns instantly, not just the second one. Cheap —
        # one 100–300ms SQL per window per ~12s of cadence.
        if storage is None:
            return
        # Windows in seconds. Skip 5m/15m — their cache TTL is only 2s
        # and short windows are already fast enough cold.
        PREWARM_WINDOWS_SEC = (3600, 14400, 43200, 86400)
        # Sleep briefly on startup so the first SQLite queries don't
        # compete with bootstrap reads.
        await asyncio.sleep(10)
        while True:
            now_ms = int(time.time() * 1000)
            for w_sec in PREWARM_WINDOWS_SEC:
                try:
                    await asyncio.to_thread(
                        storage.sampled_blocks,
                        from_ts_ms=now_ms - w_sec * 1000,
                        to_ts_ms=now_ms,
                        target_points=300,
                    )
                except Exception as e:  # noqa: BLE001
                    log.warning("prewarm.error", window=w_sec, exc=str(e))
            # Wide-window queries (12h, 24h) are the expensive ones but
            # their cache TTL is 15 s. Running every 12 s kept the loop
            # always active. 60 s cadence frees CPU for the tailer and
            # viewer requests; cold hits on wide windows are rare enough.
            await asyncio.sleep(60)

    async def version_loop():
        """Hourly check that the local monad package matches what apt
        repo offers. INFO/GREEN alert on first sight + daily reminder
        while outstanding + RECOVERED when the operator upgrades.

        Independent of `probe_loop` because the standard probe path
        re-fires WARN/CRITICAL on every tick while a probe is non-ok.
        Version availability is a transition signal, not a sustained
        condition — it wants exactly one alert per release plus a
        capped reminder cadence.

        ``enabled=false`` disables the loop entirely (no fetch, no
        alerts, no /api/version data) — useful where monad isn't
        installed via apt.
        """
        cfg = config.version_watch
        rule = VersionRule(reminder_interval_sec=cfg.reminder_interval_sec)
        # Restore state across process restarts so we don't re-fire a
        # first-time INFO for a release we've already announced. State
        # lives in the meta table; loss-tolerant — missing/corrupt state
        # just means we re-fire once (better than silent state-divergence).
        meta_key = "version_watch_state"
        if storage is not None:
            raw = await asyncio.to_thread(storage.get_meta, meta_key)
            if raw:
                try:
                    rule.load_state(json.loads(raw))
                    log.info("version_watch.state.loaded", **rule.to_state())
                except (ValueError, TypeError) as e:
                    log.warning("version_watch.state.load_failed", exc=str(e))
        # Stagger startup so the first fetch doesn't compete with
        # bootstrap reads + the reference-RPC probe.
        await asyncio.sleep(20)
        while True:
            try:
                status = await fetch_version_status(
                    package=cfg.package,
                    packages_url=cfg.packages_url,
                    skip_substrings=tuple(cfg.skip_substrings),
                    timeout_sec=cfg.timeout_sec,
                )
                state.set_version(status)
                ev = rule.on_status(status)
                if ev is not None:
                    await sink.deliver(ev)
                # Persist after every tick — _last_seen_installed updates
                # even when no event is produced, and we want the next
                # restart to resume from current observation.
                if storage is not None:
                    await asyncio.to_thread(
                        storage.put_meta, meta_key, json.dumps(rule.to_state())
                    )
                log.debug(
                    "version_watch.tick",
                    installed=status.installed,
                    latest=status.latest,
                    status=status.status,
                    error=status.error,
                )
            except Exception as e:  # noqa: BLE001
                log.error("version_watch.error", exc=str(e))
            await asyncio.sleep(max(60, int(cfg.poll_interval_sec)))

    async def validator_set_loop():
        """Polls the staking precompile for the active validator-set
        snapshot. No alerts emitted — the dashboard tile reads
        ``state.validator_set()`` and renders whatever is current.

        ``enabled=false`` disables the loop entirely (no fetch, no API
        data). Initial delay staggers startup so the first fetch doesn't
        compete with bootstrap reads.
        """
        cfg = config.validator_set
        await asyncio.sleep(30)
        while True:
            await _poll_validator_set(config, state)
            await asyncio.sleep(max(60, int(cfg.poll_interval_sec)))

    async def contract_hour_loop():
        """Keep the `contract_hour` rollup current.

        Backfills the whole history on startup if the table is empty
        (one-off for the tx_contract_block → contract_hour migration),
        then rebuilds the last two hour-buckets every 60 s so
        late-arriving enrichments are picked up without leaving stale
        aggregates in the open hour.

        Failure-safe: exceptions log and the loop continues — the
        dashboard keeps serving whatever was last successfully written.
        """
        if storage is None:
            return
        try:
            count = await asyncio.to_thread(storage.contract_hour_count)
            if count == 0:
                log.info("contract_hour.backfill.start")
                t0 = time.time()
                written = await asyncio.to_thread(storage.backfill_contract_hour)
                log.info(
                    "contract_hour.backfill.done",
                    rows=written,
                    elapsed_sec=round(time.time() - t0, 1),
                )
        except Exception as e:  # noqa: BLE001
            log.error("contract_hour.backfill.error", exc=str(e))

        while True:
            try:
                now_ms = int(time.time() * 1000)
                # Rebuild the current hour plus the previous one. The
                # previous hour might still receive late enrichments if
                # the enricher is catching up after a restart or an RPC
                # blip; rewriting it is cheap (~1 000 rollup rows) and
                # keeps the rollup authoritative.
                HOUR_MS = 3_600_000
                from_ms = ((now_ms // HOUR_MS) - 1) * HOUR_MS
                to_ms = ((now_ms // HOUR_MS) + 1) * HOUR_MS
                await asyncio.to_thread(
                    storage.rebuild_contract_hour, from_ms, to_ms
                )
            except Exception as e:  # noqa: BLE001
                log.warning("contract_hour.rebuild.error", exc=str(e))
            await asyncio.sleep(60)

    collector = asyncio.create_task(_collector_loop(
        config, sink, state, enricher=enricher,
        journal_capture_dir=journal_capture_dir,
    ))
    http = asyncio.create_task(server.serve())
    probes = asyncio.create_task(_probe_loop(config, state, sink))
    epoch = asyncio.create_task(epoch_loop(), name="epoch_probe")
    consensus = asyncio.create_task(consensus_loop(), name="consensus_tailer")
    bft_flush = asyncio.create_task(_bft_flush_loop(state, storage), name="bft_flush")
    network_signal_tick = asyncio.create_task(
        network_signal_tick_loop(), name="network_signal_tick",
    )
    process_restart_task = asyncio.create_task(
        process_restart_loop(), name="process_restart",
    )

    async def maintenance_flush_loop():
        """Send the held-alerts summary when a window closes with no event
        to trigger it. Must NOT return — task is in FIRST_COMPLETED gather."""
        if gate is None:
            await asyncio.Future()
            return
        while True:
            await asyncio.sleep(30)
            try:
                await gate.flush()
            except Exception as e:  # noqa: BLE001
                log.warning("maintenance_flush.error", exc=str(e))

    maintenance_flush = asyncio.create_task(
        maintenance_flush_loop(), name="maintenance_flush",
    )

    async def reorg_capture_backfill_loop():
        """Recover reorg journal captures whose live task got cancelled by
        an ill-timed restart. Idempotent — find_artifact skips blocks that
        already have a file. Bounded concurrency keeps journalctl polite.
        Must NOT return — task is in FIRST_COMPLETED gather."""
        if storage is None or journal_capture_dir is None:
            await asyncio.Future()
            return
        try:
            cutoff = time.time() - 12 * 3600
            rows = await asyncio.to_thread(
                storage.list_reorg_alerts_for_capture, cutoff)
            sem = asyncio.Semaphore(3)
            recovered = 0

            async def _maybe(bn: int, ts_ms: int) -> None:
                nonlocal recovered
                if find_artifact(journal_capture_dir, bn) is not None:
                    return
                async with sem:
                    path = await capture_reorg_journal(
                        CaptureRequest(block_number=bn, block_ts_ms=ts_ms),
                        journal_capture_dir,
                        flush_buffer_sec=0,
                    )
                if path is not None:
                    recovered += 1

            await asyncio.gather(
                *(_maybe(bn, ts) for bn, ts in rows),
                return_exceptions=True,
            )
            if recovered:
                log.info("reorg_capture_backfill.done",
                         recovered=recovered, scanned=len(rows))
        except Exception as e:  # noqa: BLE001
            log.warning("reorg_capture_backfill.error", exc=str(e))
        await asyncio.Future()

    reorg_backfill = asyncio.create_task(
        reorg_capture_backfill_loop(), name="reorg_capture_backfill",
    )

    tasks: set[asyncio.Task] = {
        collector, http, probes, epoch, consensus, bft_flush, network_signal_tick,
        process_restart_task, reorg_backfill, maintenance_flush,
    }
    # A worker that returns immediately would shut down the other tasks in FIRST_COMPLETED.
    if config.node.reference_rpc_url:
        tasks.add(asyncio.create_task(reference_loop(), name="reference"))
    else:
        log.info("reference_rpc.disabled")
    if config.version_watch.enabled:
        tasks.add(asyncio.create_task(version_loop(), name="version_watch"))
    else:
        log.info("version_watch.disabled")
    if config.validator_set.enabled:
        tasks.add(asyncio.create_task(validator_set_loop(), name="validator_set"))
    else:
        log.info("validator_set.disabled")
    if storage is not None:
        tasks.add(asyncio.create_task(warm_sampled_windows(), name="prewarm"))
        tasks.add(
            asyncio.create_task(contract_hour_loop(), name="contract_hour")
        )
        tasks.add(
            asyncio.create_task(planner_stats_loop(), name="planner_stats")
        )
    if config.retention.enabled and storage is not None:
        tasks.add(asyncio.create_task(_retention_loop(config, storage), name="retention"))
    else:
        log.info("retention.disabled")
    enricher_task: asyncio.Task | None = None
    if enricher is not None:
        enricher_task = asyncio.create_task(enricher.run(), name="enricher")
        tasks.add(enricher_task)
        tasks.add(asyncio.create_task(
            enrichment_health_loop(), name="enrichment_health",
        ))

    done, pending = await asyncio.wait(
        tasks,
        return_when=asyncio.FIRST_COMPLETED,
    )
    if http in pending:
        # Cancelling serve() mid-lifespan makes every restart log a
        # CancelledError traceback; ask uvicorn to exit on its own first.
        pending.discard(http)
        await stop_server(server, http)
    for t in pending:
        t.cancel()
    for t in done:
        # surface any exception
        exc = t.exception()
        if exc:
            log.error("task.exited", task=t.get_name(), exc=str(exc))
    if receipts_client is not None:
        await receipts_client.close()
    return 0


async def stop_server(server, task: asyncio.Task, grace_sec: float = 5.0) -> None:
    """Let uvicorn run its own shutdown; cancel only if it overstays."""
    server.should_exit = True
    try:
        await asyncio.wait_for(asyncio.shield(task), grace_sec)
    except TimeoutError:
        task.cancel()
    except Exception as e:  # noqa: BLE001
        log.error("task.exited", task="http", exc=str(e))


async def _cmd_ping(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    sink = _build_sink(config)
    await sink.deliver(
        AlertEvent(
            rule="ping",
            severity=Severity.INFO,
            key=f"ping:{time.monotonic()}",
            title="monad-ops ping",
            detail=(
                f"Alert channel alive. Node: {config.node.name}. "
                f"Stall thresholds: "
                f"{config.rules.stall.warn_after_sec}s / "
                f"{config.rules.stall.critical_after_sec}s."
            ),
        )
    )
    print("ping delivered", file=sys.stderr)
    return 0


async def _cmd_maintenance(args: argparse.Namespace) -> int:
    """Open, close or show the alert-delivery maintenance window.

    The window lives in the meta table so the running service picks it up
    within seconds, no restart needed; the dashboard keeps recording, only
    Telegram goes quiet until the window ends, then one summary follows.
    """
    config = load_config(args.config)
    if not config.persistence.enabled:
        print("maintenance: needs [persistence] enabled — the service reads the "
              "window from state.db", file=sys.stderr)
        return 2
    path = Path(config.persistence.path).resolve()
    if not path.exists():
        # Storage() would create an empty database here and the service,
        # reading its own file, would never see the window.
        print(f"maintenance: no database at {path}; run from the service's "
              f"working directory", file=sys.stderr)
        return 2
    storage = Storage(path)
    try:
        now = time.time()
        if args.off:
            _since, until = storage.maintenance_window()
            if until is None or until <= now:
                print(f"maintenance: no window open ({path})", file=sys.stderr)
                return 0
            storage.open_maintenance(now)
            print(f"maintenance: closed, the service sends the summary ({path})",
                  file=sys.stderr)
            return 0
        if args.minutes is not None:
            if args.minutes <= 0:
                print("maintenance: --minutes must be positive", file=sys.stderr)
                return 2
            until = now + args.minutes * 60
            storage.open_maintenance(until)
            print(f"maintenance: open until {_fmt_utc(until)} ({args.minutes} min, {path})",
                  file=sys.stderr)
            return 0
        since, until = storage.maintenance_window()
        if until is not None and until > now:
            print(f"maintenance: open until {_fmt_utc(until)} ({path})", file=sys.stderr)
        elif since is not None:
            print(f"maintenance: closed, summary pending ({path})", file=sys.stderr)
        else:
            print(f"maintenance: closed ({path})", file=sys.stderr)
        return 0
    except sqlite3.OperationalError as e:
        print(f"maintenance: state.db busy ({e}); retry in a few seconds", file=sys.stderr)
        return 1
    finally:
        storage.close()


def _fmt_utc(epoch: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%SZ", time.gmtime(epoch))


async def _cmd_replay_export(args: argparse.Namespace) -> int:
    """Static replay artifact for a window — JSON data + optional HTML viewer."""
    config = load_config(args.config)
    if not config.persistence.enabled:
        print("replay-export requires persistence to be enabled in config",
              file=sys.stderr)
        return 1
    storage = Storage(config.persistence.path)

    from_ts_ms = _parse_ts(args.from_ts)
    to_ts_ms = _parse_ts(args.to_ts)
    if to_ts_ms <= from_ts_ms:
        print(f"--to ({args.to_ts}) must be after --from ({args.from_ts})",
              file=sys.stderr)
        return 1

    data = assemble_window_data(
        storage, from_ts_ms, to_ts_ms,
        sampled_points=args.points,
    )

    out_path = Path(args.out)
    if args.format == "json":
        out_path.write_text(_json_pretty(data))
    else:
        chart_js = (
            Path(__file__).parent / "dashboard" / "static" / "vendor"
            / "chart.umd.min.js"
        )
        html_doc = render_static_html(
            data, node_name=config.node.name, chart_js_path=chart_js,
        )
        out_path.write_text(html_doc)

    print(
        f"wrote {out_path} ({out_path.stat().st_size:,} bytes); "
        f"window {data['window']['from_iso']} → {data['window']['to_iso']}; "
        f"{data['aggregate'].get('blocks', 0):,} blocks · "
        f"{data['consensus'].get('rounds_total', 0):,} rounds · "
        f"{data['base_fee'].get('samples', 0):,} base-fee samples",
        file=sys.stderr,
    )
    return 0


def _parse_ts(s: str) -> int:
    """Parse "YYYY-MM-DD HH:MM[:SS]" UTC OR raw ms-epoch into ms.

    A pure integer string is treated as already-in-ms. Otherwise we
    parse as UTC — operators usually copy timestamps from Foundation
    announcements which are UTC.
    """
    s = s.strip()
    if s.isdigit():
        return int(s)
    from datetime import datetime
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S",
                "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
        try:
            return int(
                datetime.strptime(s, fmt)
                .replace(tzinfo=UTC)
                .timestamp() * 1000
            )
        except ValueError:
            continue
    raise ValueError(
        f"could not parse timestamp {s!r}; "
        "expected 'YYYY-MM-DD HH:MM[:SS]' UTC or raw milliseconds"
    )


def _json_pretty(d: dict) -> str:
    import json
    return json.dumps(d, indent=2, sort_keys=False)


async def _cmd_replay(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    retry = RetrySpikeRule(
        window=config.rules.retry_spike.window,
        warn_pct=config.rules.retry_spike.warn_pct,
        critical_pct=config.rules.retry_spike.critical_pct,
        min_window_tx_avg=config.rules.retry_spike.min_window_tx_avg,
    )
    count = 0
    total_tx = 0
    total_retried = 0
    max_rtp = 0.0
    first: ExecBlock | None = None
    last: ExecBlock | None = None

    async for item in tail_execution_blocks(lookback=args.since, follow=False):
        if isinstance(item, TailError):
            break
        if not isinstance(item, ExecBlock):
            continue
        count += 1
        total_tx += item.tx_count
        total_retried += item.retried
        max_rtp = max(max_rtp, item.retry_pct)
        first = first or item
        last = item
        ev = retry.on_block(item)
        if ev is not None:
            print(f"  ALERT: {ev.severity.value}  {ev.detail}")
        if count >= args.limit:
            break

    print(f"parsed {count} blocks")
    if first and last:
        print(f"range: {first.block_number} .. {last.block_number} "
              f"(span {last.block_number - first.block_number})")
        if total_tx:
            print(f"cumulative retry: {total_retried}/{total_tx} = "
                  f"{100 * total_retried / total_tx:.2f}%")
        print(f"peak per-block retry_pct: {max_rtp}%")
    return 0


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="monad-ops")
    p.add_argument("-c", "--config", type=Path, default=None,
                   help="path to config.toml (default: ./config.toml or $MONAD_OPS_CONFIG)")
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run collector + dashboard HTTP server")
    run.add_argument("--host", default="127.0.0.1")
    run.add_argument("--port", type=int, default=8873)

    sub.add_parser("ping", help="send a test alert to the configured channel")
    m = sub.add_parser(
        "maintenance",
        help="hold Telegram delivery for planned node work (alerts are still recorded)",
    )
    m.add_argument("--minutes", type=int, default=None,
                   help="open a window for this many minutes from now")
    m.add_argument("--off", action="store_true", help="close the window now")
    r = sub.add_parser("replay", help="parse journal history without alerting live")
    r.add_argument("--since", default="10 minutes ago")
    r.add_argument("--limit", type=int, default=10_000)

    rx = sub.add_parser(
        "replay-export",
        help="export a static replay artifact (HTML or JSON) for a window",
    )
    rx.add_argument("--from", dest="from_ts", required=True,
                    help="window start: 'YYYY-MM-DD HH:MM' UTC or raw ms-epoch")
    rx.add_argument("--to", dest="to_ts", required=True,
                    help="window end: 'YYYY-MM-DD HH:MM' UTC or raw ms-epoch")
    rx.add_argument("--out", required=True, help="output file path")
    rx.add_argument("--format", choices=("html", "json"), default="html",
                    help="output format (default: html — single self-contained file)")
    rx.add_argument("--points", type=int, default=300,
                    help="downsampled-series target bin count (default: 300)")

    return p.parse_args()


def _configure_logging() -> None:
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(20),  # INFO
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer(colors=False),
        ],
    )


def main() -> int:
    _configure_logging()
    args = _parse_args()
    handlers = {
        "run": _cmd_run,
        "ping": _cmd_ping,
        "maintenance": _cmd_maintenance,
        "replay": _cmd_replay,
        "replay-export": _cmd_replay_export,
    }
    return asyncio.run(handlers[args.cmd](args))


if __name__ == "__main__":
    sys.exit(main())
