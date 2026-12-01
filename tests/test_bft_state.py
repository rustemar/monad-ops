"""Tests for the bft consensus accumulator + storage layer.

Covers:
  * Storage round-trip for the bft_minute table (insert, replace,
    window aggregate, prune-on-retention).
  * State.add_consensus_event minute-bucketing + roll-over.
  * State snapshot fields (validator_timeout_pct_5m etc.) including
    the in-progress bucket so the live dashboard isn't a minute behind.
  * State.bootstrap_bft_from_storage rehydration after a restart.
"""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from unittest.mock import patch

from monad_ops.parser import ConsensusEvent, ConsensusEventKind
from monad_ops.state import State
from monad_ops.storage import BftBaseFee, BftMinute, Storage

# Fixed reference timestamp inside a known minute boundary so tests
# don't depend on wall-clock drift. 2026-04-24T06:00:00Z = 1777003200000.
_T0_MS = 1_777_003_200_000  # minute boundary
_MIN_MS = 60_000


def _mk_event(
    kind: ConsensusEventKind,
    *,
    offset_ms: int = 0,
    round_num: int = 27_597_178,
    epoch: int | None = 549,
) -> ConsensusEvent:
    return ConsensusEvent(
        kind=kind,
        round=round_num,
        epoch=None if kind is ConsensusEventKind.LOCAL_TIMEOUT else epoch,
        ts_ms=_T0_MS + offset_ms,
        leader=("0x" + "ab" * 32) if kind is ConsensusEventKind.LOCAL_TIMEOUT else None,
        next_leader=("0x" + "cd" * 32) if kind is ConsensusEventKind.LOCAL_TIMEOUT else None,
    )


# ── Storage layer ────────────────────────────────────────────────────────

def test_bft_minute_round_trip(tmp_path: Path) -> None:
    """upsert_bft_minute writes; load_recent_bft_minutes reads back ascending."""
    storage = Storage(tmp_path / "state.db")
    minutes = [
        BftMinute(ts_minute=_T0_MS + i * _MIN_MS,
                  rounds_total=150 + i,
                  rounds_tc=i,
                  local_timeouts=i // 2)
        for i in range(5)
    ]
    for m in minutes:
        storage.upsert_bft_minute(m)

    loaded = storage.load_recent_bft_minutes(limit=10)
    assert len(loaded) == 5
    assert [m.ts_minute for m in loaded] == [_T0_MS + i * _MIN_MS for i in range(5)]
    assert loaded[2].rounds_tc == 2
    storage.close()


def test_bft_minute_replace_semantics(tmp_path: Path) -> None:
    """Re-writing the same ts_minute REPLACES — collector flushes the
    in-progress minute incrementally, so each upsert overwrites."""
    storage = Storage(tmp_path / "state.db")
    storage.upsert_bft_minute(BftMinute(_T0_MS, 100, 1, 0))
    storage.upsert_bft_minute(BftMinute(_T0_MS, 150, 2, 1))  # cumulative

    loaded = storage.load_recent_bft_minutes(limit=10)
    assert len(loaded) == 1
    assert loaded[0].rounds_total == 150
    assert loaded[0].rounds_tc == 2
    assert loaded[0].local_timeouts == 1
    storage.close()


def test_bft_window_aggregate_computes_timeout_pct(tmp_path: Path) -> None:
    """load_bft_window sums across buckets and returns the
    chain-wide validator-timeout %."""
    storage = Storage(tmp_path / "state.db")
    # 3 minutes, 100 rounds each, 3 TC total → 1.0% timeout pct
    storage.upsert_bft_minute(BftMinute(_T0_MS,            100, 1, 0))
    storage.upsert_bft_minute(BftMinute(_T0_MS + _MIN_MS,  100, 1, 2))
    storage.upsert_bft_minute(BftMinute(_T0_MS + 2*_MIN_MS, 100, 1, 1))

    summary = storage.load_bft_window(_T0_MS, _T0_MS + 3 * _MIN_MS)
    assert summary["minutes"] == 3
    assert summary["rounds_total"] == 300
    assert summary["rounds_tc"] == 3
    assert summary["local_timeouts"] == 3
    assert summary["validator_timeout_pct"] == 1.0
    assert summary["local_timeout_per_min"] == 1.0
    storage.close()


def test_list_bft_minutes_returns_dicts_with_precomputed_pct(tmp_path: Path) -> None:
    """list_bft_minutes serves the per-minute series for the chart.
    Each row carries a precomputed timeout_pct so the dashboard
    doesn't repeat the division per point."""
    storage = Storage(tmp_path / "state.db")
    storage.upsert_bft_minute(BftMinute(_T0_MS,            200, 4, 0))    # 2%
    storage.upsert_bft_minute(BftMinute(_T0_MS + _MIN_MS,  100, 0, 0))    # 0%
    storage.upsert_bft_minute(BftMinute(_T0_MS + 2*_MIN_MS, 50, 5, 1))    # 10%

    rows = storage.list_bft_minutes(_T0_MS, _T0_MS + 3 * _MIN_MS)
    assert len(rows) == 3
    assert rows[0]["timeout_pct"] == 2.0
    assert rows[1]["timeout_pct"] == 0.0
    assert rows[2]["timeout_pct"] == 10.0
    # Ascending by timestamp — chart consumer relies on order.
    assert rows[0]["t"] < rows[1]["t"] < rows[2]["t"]
    storage.close()


def test_list_bft_minutes_filters_by_window(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "state.db")
    storage.upsert_bft_minute(BftMinute(_T0_MS - _MIN_MS, 100, 1, 0))  # before
    storage.upsert_bft_minute(BftMinute(_T0_MS,           100, 1, 0))  # inside
    storage.upsert_bft_minute(BftMinute(_T0_MS + _MIN_MS, 100, 1, 0))  # inside
    storage.upsert_bft_minute(BftMinute(_T0_MS + 5*_MIN_MS, 100, 1, 0))  # after

    rows = storage.list_bft_minutes(_T0_MS, _T0_MS + _MIN_MS)
    assert len(rows) == 2
    storage.close()


def test_bft_base_fee_round_trip(tmp_path: Path) -> None:
    """insert_bft_base_fee + list_bft_base_fee round-trip per-block samples."""
    storage = Storage(tmp_path / "state.db")
    samples = [
        BftBaseFee(block_seq=27_470_000 + i,
                   ts_ms=_T0_MS + i * 400,            # ~2.5 blocks/sec cadence
                   base_fee_wei=100_000_000_000)       # 100 gwei floor
        for i in range(5)
    ]
    for s in samples:
        storage.insert_bft_base_fee(s)

    rows = storage.list_bft_base_fee(_T0_MS, _T0_MS + 5 * 400)
    assert len(rows) == 5
    assert rows[0]["block_seq"] == 27_470_000
    assert rows[0]["base_fee_gwei"] == 100.0
    storage.close()


def test_get_proposers_returns_only_blocks_we_saw_proposed(tmp_path: Path) -> None:
    """Leader attribution: block_seq → proposer key.

    The gap case is the one that matters — a reorged block we never saw
    a proposal for must be absent, not guessed.
    """
    storage = Storage(tmp_path / "state.db")
    key_a = "02" + "a" * 64
    key_b = "03" + "b" * 64
    storage.insert_bft_base_fee(BftBaseFee(500, _T0_MS, 100_000_000_000, key_a))
    storage.insert_bft_base_fee(BftBaseFee(501, _T0_MS + 400, 100_000_000_000, key_b))
    # Seen, but written before the author column existed.
    storage.insert_bft_base_fee(BftBaseFee(502, _T0_MS + 800, 100_000_000_000))

    got = storage.get_proposers([500, 501, 502, 999])
    assert got == {500: key_a, 501: key_b}
    assert storage.get_proposers([]) == {}
    storage.close()


def test_get_proposers_chunks_past_the_sqlite_variable_limit(tmp_path: Path) -> None:
    """SQLite caps host variables at 999 by default; a wide reorg window
    would blow straight past that as one IN clause."""
    storage = Storage(tmp_path / "state.db")
    for i in range(1200):
        storage.insert_bft_base_fee(
            BftBaseFee(i, _T0_MS + i, 100_000_000_000, f"02{i:064d}")
        )

    got = storage.get_proposers(range(1200))
    assert len(got) == 1200
    assert got[0] == f"02{0:064d}"
    assert got[1199] == f"02{1199:064d}"
    storage.close()


def test_bft_base_fee_author_column_is_added_to_an_older_db(tmp_path: Path) -> None:
    """Forward-migration: a DB created before the author column opens
    cleanly and gains it, keeping the rows already there."""
    db = tmp_path / "state.db"
    conn = sqlite3.connect(db)
    conn.execute(
        """CREATE TABLE bft_base_fee (
               block_seq    INTEGER PRIMARY KEY,
               ts_ms        INTEGER NOT NULL,
               base_fee_wei INTEGER NOT NULL
           )"""
    )
    conn.execute(
        "INSERT INTO bft_base_fee VALUES (?, ?, ?)",
        (77, _T0_MS, 100_000_000_000),
    )
    conn.commit()
    conn.close()

    storage = Storage(db)
    cols = {
        r[1] for r in storage._conn.execute("PRAGMA table_info(bft_base_fee)")
    }
    assert "author" in cols
    # The pre-existing row survived and simply has no proposer.
    assert storage.get_proposers([77]) == {}
    storage.insert_bft_base_fee(BftBaseFee(78, _T0_MS + 400, 1, "02" + "c" * 64))
    assert storage.get_proposers([77, 78]) == {78: "02" + "c" * 64}
    storage.close()


def test_bft_base_fee_ignore_on_rebroadcast(tmp_path: Path) -> None:
    """A proposal is rebroadcast 2-3× per round; INSERT OR IGNORE keeps
    only the first observation. If two rebroadcasts disagreed (peer
    sent inconsistent base_fee), the first one — not the latest — is
    canonical."""
    storage = Storage(tmp_path / "state.db")
    storage.insert_bft_base_fee(BftBaseFee(100, _T0_MS, 100_000_000_000))
    # Rebroadcast — same block, same ts (same proposal in flight), same
    # base_fee. IGNORE means this is a no-op.
    storage.insert_bft_base_fee(BftBaseFee(100, _T0_MS + 50, 200_000_000_000))

    rows = storage.list_bft_base_fee(_T0_MS, _T0_MS + 1000)
    assert len(rows) == 1
    assert rows[0]["base_fee_gwei"] == 100.0    # first wins
    storage.close()


def test_sampled_bft_base_fee_buckets_long_window(tmp_path: Path) -> None:
    """For arbitrary windows the chart needs avg/min/max per bin so a
    24h view doesn't return 200 K rows."""
    storage = Storage(tmp_path / "state.db")
    # 100 samples spread across 100 seconds; values walk between 100 and 110 gwei.
    for i in range(100):
        wei = (100 + (i % 11)) * 1_000_000_000
        storage.insert_bft_base_fee(
            BftBaseFee(block_seq=200 + i, ts_ms=_T0_MS + i * 1000, base_fee_wei=wei)
        )

    bins = storage.sampled_bft_base_fee(_T0_MS, _T0_MS + 100_000, target_points=10)
    assert 1 <= len(bins) <= 10
    # Each bin reports avg/min/max — the chart envelope.
    assert "base_fee_gwei_avg" in bins[0]
    assert "base_fee_gwei_min" in bins[0]
    assert "base_fee_gwei_max" in bins[0]
    # min ≤ avg ≤ max in every bin
    for b in bins:
        assert b["base_fee_gwei_min"] <= b["base_fee_gwei_avg"] <= b["base_fee_gwei_max"]
    storage.close()


def test_proposal_event_does_not_increment_round_counters() -> None:
    """PROPOSAL is per-block fee data, not consensus-round flow.
    State.add_consensus_event must skip the minute-bucket math so a
    rebroadcast of an old proposal doesn't pollute timeout_pct."""
    state = State()
    proposal = ConsensusEvent(
        kind=ConsensusEventKind.PROPOSAL,
        round=27_597_178,
        epoch=None,
        ts_ms=_T0_MS,
        block_seq=27_470_000,
        base_fee=100_000_000_000,
    )
    state.add_consensus_event(proposal)

    snap = state.snapshot()
    # No round increment, no TC, no local fire — the snapshot stays cold.
    assert snap.bft_rounds_observed_5m == 0
    assert snap.validator_timeout_pct_5m == 0.0


def test_bft_window_empty_returns_zeros(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "state.db")
    summary = storage.load_bft_window(_T0_MS, _T0_MS + 5 * _MIN_MS)
    assert summary["minutes"] == 0
    assert summary["rounds_total"] == 0
    assert summary["validator_timeout_pct"] == 0.0
    assert summary["local_timeout_per_min"] == 0.0
    storage.close()


def test_prune_older_than_drops_old_bft_minutes(tmp_path: Path) -> None:
    """Retention sweep must include bft_minute + bft_base_fee or the
    bft layer grows unbounded after the operator turns on prune."""
    storage = Storage(tmp_path / "state.db")
    now_ms = int(time.time() * 1000)
    # one row well inside retention, one well outside
    fresh = now_ms - _MIN_MS               # 1 minute ago
    stale = now_ms - 30 * 86400_000         # 30 days ago
    storage.upsert_bft_minute(BftMinute(fresh, 100, 0, 0))
    storage.upsert_bft_minute(BftMinute(stale, 100, 0, 0))
    storage.insert_bft_base_fee(BftBaseFee(1000, fresh, 100_000_000_000))
    storage.insert_bft_base_fee(BftBaseFee(2000, stale, 100_000_000_000))

    deleted = storage.prune_older_than(keep_days=7)
    assert deleted.get("bft_minute", 0) >= 1
    assert deleted.get("bft_base_fee", 0) >= 1

    remaining = storage.load_recent_bft_minutes(limit=10)
    assert len(remaining) == 1
    assert remaining[0].ts_minute == fresh
    base_remaining = storage.list_bft_base_fee(0, now_ms + 1)
    assert len(base_remaining) == 1
    assert base_remaining[0]["block_seq"] == 1000
    storage.close()


# ── State accumulator ────────────────────────────────────────────────────

def test_add_consensus_event_increments_current_bucket() -> None:
    """All events inside one minute land in the in-progress bucket; the
    snapshot's 5m window includes the in-progress bucket so the live
    dashboard isn't a minute behind."""
    state = State()
    # 95 QC + 5 TC + 2 local timeouts in the same minute
    for _ in range(95):
        state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_QC))
    for _ in range(5):
        state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_TC))
    for _ in range(2):
        state.add_consensus_event(_mk_event(ConsensusEventKind.LOCAL_TIMEOUT))

    # Pin time.time so the 5m window reliably covers the bucket.
    with patch("monad_ops.state.time.time", return_value=(_T0_MS + 30_000) / 1000):
        snap = state.snapshot()
    assert snap.bft_rounds_observed_5m == 100
    assert snap.bft_local_timeouts_5m == 2
    assert snap.validator_timeout_pct_5m == 5.0   # 5 / 100 * 100
    assert snap.local_timeout_per_min_5m == 2.0   # 2 events / 1 minute


def test_minute_rollover_closes_bucket_and_starts_fresh() -> None:
    """Crossing a minute boundary closes the prior bucket into the
    deque and resets counters for the new minute."""
    state = State()
    state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_QC, offset_ms=0))
    state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_TC, offset_ms=0))
    # Cross into the next minute
    state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_QC, offset_ms=_MIN_MS + 1))

    with patch("monad_ops.state.time.time", return_value=(_T0_MS + _MIN_MS + 30_000) / 1000):
        snap = state.snapshot()
    # 5m window covers both buckets: 2 + 1 = 3 rounds, 1 TC.
    assert snap.bft_rounds_observed_5m == 3
    assert snap.validator_timeout_pct_5m == round(1 / 3 * 100, 2)


def test_snapshot_zero_when_no_events() -> None:
    """Cold start: no bft data yet → all four fields read as 0,
    not None and not stale."""
    state = State()
    snap = state.snapshot()
    assert snap.validator_timeout_pct_5m == 0.0
    assert snap.local_timeout_per_min_5m == 0.0
    assert snap.bft_rounds_observed_5m == 0
    assert snap.bft_local_timeouts_5m == 0


def test_window_excludes_buckets_outside_5m_horizon() -> None:
    """A bucket older than the 5m horizon must not contribute — proves
    the per-bucket cutoff filter actually filters."""
    state = State()
    # One event 10 minutes ago.
    old = _mk_event(ConsensusEventKind.ROUND_ADVANCE_TC,
                    offset_ms=-10 * _MIN_MS)
    state.add_consensus_event(old)
    # One event right now.
    new = _mk_event(ConsensusEventKind.ROUND_ADVANCE_QC, offset_ms=0)
    state.add_consensus_event(new)

    # Pin the clock to "now == _T0_MS"; 5m window covers offsets ≥ -300_000.
    with patch("monad_ops.state.time.time", return_value=_T0_MS / 1000):
        snap = state.snapshot()
    # Only the QC at offset 0 is inside the window.
    assert snap.bft_rounds_observed_5m == 1
    assert snap.validator_timeout_pct_5m == 0.0


def test_bulk_write_bft_persists_minutes_and_base_fees(tmp_path: Path) -> None:
    """One transaction writes both classes — the iter-20 batching path."""
    storage = Storage(tmp_path / "state.db")
    minutes = [
        BftMinute(_T0_MS, 100, 1, 0),
        BftMinute(_T0_MS + _MIN_MS, 95, 0, 1),
    ]
    base_fees = [
        BftBaseFee(100, _T0_MS, 100_000_000_000),
        BftBaseFee(101, _T0_MS + 400, 100_000_000_000),
    ]
    written = storage.bulk_write_bft(minutes, base_fees)
    assert written == (2, 2)

    assert storage.load_recent_bft_minutes(limit=10) == minutes
    bf_rows = storage.list_bft_base_fee(_T0_MS, _T0_MS + 1000)
    assert len(bf_rows) == 2
    storage.close()


def test_bulk_write_bft_empty_inputs_no_op(tmp_path: Path) -> None:
    """Flush ticks may have nothing to write — must not BEGIN a txn."""
    storage = Storage(tmp_path / "state.db")
    written = storage.bulk_write_bft([], [])
    assert written == (0, 0)
    assert storage.load_recent_bft_minutes(limit=10) == []
    storage.close()


def test_bulk_write_bft_replace_semantics_for_minutes(tmp_path: Path) -> None:
    """REPLACE on bft_minute means flushing the in-progress bucket
    every second is idempotent — counters grow as more events land
    but the row count stays at one per minute."""
    storage = Storage(tmp_path / "state.db")
    storage.bulk_write_bft([BftMinute(_T0_MS, 50, 0, 0)], [])
    storage.bulk_write_bft([BftMinute(_T0_MS, 100, 1, 0)], [])  # later flush
    rows = storage.load_recent_bft_minutes(limit=10)
    assert len(rows) == 1
    assert rows[0].rounds_total == 100
    assert rows[0].rounds_tc == 1
    storage.close()


def test_drain_bft_pending_returns_closed_and_in_progress() -> None:
    """The flush loop reads (closed_minutes, base_fees, in_progress)
    in one snapshot. After drain the closed/base-fee buffers must be
    empty; the in-progress bucket stays in-memory."""
    state = State()
    # 3 events in minute 0
    for _ in range(3):
        state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_QC))
    # cross into minute 1 — closes the previous bucket into pending
    state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_TC,
                                        offset_ms=_MIN_MS + 1))
    # one base fee sample
    state.add_consensus_event(ConsensusEvent(
        kind=ConsensusEventKind.PROPOSAL,
        round=1, epoch=None, ts_ms=_T0_MS,
        block_seq=27_000_000, base_fee=100_000_000_000,
    ))

    closed, base_fees, in_progress = state.drain_bft_pending()
    assert len(closed) == 1
    assert closed[0].rounds_total == 3
    assert len(base_fees) == 1
    assert base_fees[0].block_seq == 27_000_000
    assert in_progress is not None
    assert in_progress.rounds_total == 1   # the TC event in minute 1
    assert in_progress.rounds_tc == 1

    # Second drain should return empty closed + empty base-fees +
    # the in-progress bucket still present (REPLACE keeps it idempotent
    # on storage).
    closed2, base_fees2, in_progress2 = state.drain_bft_pending()
    assert closed2 == []
    assert base_fees2 == []
    assert in_progress2 is not None
    assert in_progress2.rounds_total == 1


def test_proposal_only_buffers_base_fee_no_round_count() -> None:
    """A PROPOSAL must not touch round/timeout counters but MUST
    accumulate a base-fee sample for the next flush."""
    state = State()
    state.add_consensus_event(ConsensusEvent(
        kind=ConsensusEventKind.PROPOSAL,
        round=1, epoch=None, ts_ms=_T0_MS,
        block_seq=27_000_001, base_fee=100_000_000_000,
    ))
    closed, base_fees, in_progress = state.drain_bft_pending()
    assert closed == []
    assert in_progress is None    # no round events yet → no current bucket
    assert len(base_fees) == 1
    assert base_fees[0].block_seq == 27_000_001


def test_bootstrap_bft_from_storage_rehydrates_buckets(tmp_path: Path) -> None:
    """A restarted process should see prior minute buckets immediately,
    not start cold for 5 minutes."""
    storage = Storage(tmp_path / "state.db")
    # Seed three minutes of pre-restart data
    base = _T0_MS - 3 * _MIN_MS
    for i in range(3):
        storage.upsert_bft_minute(BftMinute(
            ts_minute=base + i * _MIN_MS,
            rounds_total=120,
            rounds_tc=2,
            local_timeouts=1,
        ))

    state = State(storage=storage)
    n = state.bootstrap_bft_from_storage(limit=300)
    assert n == 3

    # Pin clock to T0 so the 5m window includes all three seeded minutes.
    with patch("monad_ops.state.time.time", return_value=_T0_MS / 1000):
        snap = state.snapshot()
    assert snap.bft_rounds_observed_5m == 360
    assert snap.bft_local_timeouts_5m == 3
    assert snap.validator_timeout_pct_5m == round(6 / 360 * 100, 2)
    storage.close()


def test_restart_resumes_persisted_consensus_minute_without_counting_it_twice(tmp_path):
    path = tmp_path / "state.db"
    storage = Storage(path)
    state = State(storage=storage)
    kinds = ConsensusEventKind
    for kind, count in [
        (kinds.ROUND_ADVANCE_QC, 8), (kinds.ROUND_ADVANCE_TC, 2), (kinds.LOCAL_TIMEOUT, 2),
        (kinds.NETWORK_DECRYPT_FAIL, 3), (kinds.NETWORK_SESSION_TIMEOUT, 4),
        (kinds.NETWORK_TIMESTAMP_INVALID, 5),
    ]:
        for _ in range(count):
            state.add_consensus_event(_mk_event(kind, offset_ms=5_000))
    closed, fees, current = state.drain_bft_pending()
    assert current == BftMinute(_T0_MS, 10, 2, 2, 3, 4, 5)
    storage.bulk_write_bft([*closed, current], fees)
    storage.close()

    for extra_rounds in (1, 2):
        storage = Storage(path)
        try:
            state = State(storage=storage)
            assert state.bootstrap_bft_from_storage(360) == 1
            assert state.drain_bft_pending() == ([], [], None)
            state.add_consensus_event(_mk_event(kinds.ROUND_ADVANCE_QC, offset_ms=50_000))
            expected = BftMinute(_T0_MS, 10 + extra_rounds, 2, 2, 3, 4, 5)
            closed, fees, current = state.drain_bft_pending()
            assert (closed, fees, current) == ([], [], expected)
            storage.bulk_write_bft([current], fees)
            persisted = storage.load_bft_window(_T0_MS, _T0_MS)
            with patch("monad_ops.state.time.time", return_value=_T0_MS / 1000 + 50):
                snap = state.snapshot()
            assert snap.bft_rounds_observed_5m == persisted["rounds_total"] == 10 + extra_rounds
            assert snap.validator_timeout_pct_5m == persisted["validator_timeout_pct"]
            assert snap.local_timeout_per_min_5m == persisted["local_timeout_per_min"] == 2.0
            if extra_rounds == 2:
                state.add_consensus_event(_mk_event(kinds.ROUND_ADVANCE_TC, offset_ms=_MIN_MS))
                closed, fees, current = state.drain_bft_pending()
                assert closed == [expected] and current == BftMinute(_T0_MS + _MIN_MS, 1, 1, 0)
                storage.bulk_write_bft([*closed, current], fees)
                assert storage.load_recent_bft_minutes(2) == [expected, current]
        finally:
            storage.close()


def test_bootstrap_preserves_finished_minute_until_next_live_minute(tmp_path):
    storage = Storage(tmp_path / "state.db")
    try:
        previous = BftMinute(_T0_MS, 10, 2, 2, 3, 4, 5)
        storage.upsert_bft_minute(previous)
        state = State(storage=storage)
        state.bootstrap_bft_from_storage(360)
        # A proposal writes a fee sample independently of the round counters.
        state.add_consensus_event(ConsensusEvent(
            kind=ConsensusEventKind.PROPOSAL, round=1, epoch=None,
            ts_ms=_T0_MS + _MIN_MS, block_seq=123, base_fee=456,
        ))
        closed, fees, current = state.drain_bft_pending()
        assert not closed and current is None
        assert fees == [BftBaseFee(123, _T0_MS + _MIN_MS, 456)]
        state.add_consensus_event(_mk_event(ConsensusEventKind.ROUND_ADVANCE_QC, offset_ms=_MIN_MS))
        closed, _, current = state.drain_bft_pending()
        assert not closed and current == BftMinute(_T0_MS + _MIN_MS, 1, 0, 0)
        storage.bulk_write_bft([current], fees)
        assert storage.load_recent_bft_minutes(2) == [previous, current]
    finally:
        storage.close()
