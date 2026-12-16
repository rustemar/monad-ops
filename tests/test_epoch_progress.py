"""Tests for State._epoch_progress typical-length calculation.

The median is computed only from *fully bracketed* epochs — those with
both their predecessor and successor present in the in-memory map.
Without that filter, the oldest epoch in the map is always partial
(scan_epoch_history starts mid-epoch) and skews the median ~half. Bug
observed live 2026-04-26: typical=24K reported vs real ~50K, with
blocks_in already overrun, leaving the bar pegged at 100% indefinitely.
"""

from __future__ import annotations

import pytest

from monad_ops.state import State
from monad_ops.storage import Storage


def test_interrupted_epoch_rollover_keeps_previous_pair_after_reopen(tmp_path):
    path = tmp_path / "epochs.db"
    storage = Storage(path)
    state = State(storage=storage)
    state.observe_epoch(9, 801)
    state.observe_epoch(9, 900)
    storage._conn.execute("""
        CREATE TRIGGER fail_first_seq BEFORE INSERT ON meta
        WHEN NEW.key = 'epoch_current_first_seq'
        BEGIN SELECT RAISE(ABORT, 'simulated write failure'); END
    """)
    state.observe_epoch(10, 901)
    assert state._epoch_progress()[:2] == (10, 1)
    storage.close()

    reopened = Storage(path)
    try:
        restored = State(storage=reopened)
        restored.bootstrap_carried_epoch_length()
        assert (restored._carried_current_epoch, restored._carried_current_first_seq) == (9, 801)
        reopened._conn.execute("DROP TRIGGER fail_first_seq")
        restored.observe_epoch(10, 902)
        assert restored._epoch_progress()[:2] == (10, 1)
        restored.observe_epoch_history([(901, 10)], complete=True)
        assert restored._epoch_progress()[:2] == (10, 2)
        assert reopened.get_meta("epoch_current") == "10"
        assert reopened.get_meta("epoch_current_first_seq") == "901"
    finally:
        reopened.close()


@pytest.mark.parametrize(("epoch", "first"), [
    ("10", None), (None, "901"), ("10", "invalid"), ("0", "901"),
])
def test_incomplete_legacy_epoch_position_allows_fresh_seed(tmp_path, epoch, first):
    storage = Storage(tmp_path / "epochs.db")
    try:
        storage.put_meta("epoch_typical_length", "100")
        if epoch is not None:
            storage.put_meta("epoch_current", epoch)
        if first is not None:
            storage.put_meta("epoch_current_first_seq", first)
        state = State(storage=storage)
        state.bootstrap_carried_epoch_length()
        assert state._carried_current_epoch is None
        assert state._carried_current_first_seq is None
        state.observe_epoch(10, 902)
        assert state._epoch_progress()[:3] == (10, 1, 100)
    finally:
        storage.close()


def test_earlier_first_sequence_retried_after_failed_write(tmp_path, monkeypatch):
    storage = Storage(tmp_path / "epochs.db")
    try:
        # A complete pair written by a previous release.
        storage.put_meta("epoch_current", "10")
        storage.put_meta("epoch_current_first_seq", "905")
        state = State(storage=storage)
        state.bootstrap_carried_epoch_length()
        state.observe_epoch(10, 910)
        assert state._epoch_progress()[:2] == (10, 6)
        with monkeypatch.context() as patch:
            def fail_write(*args):
                raise OSError("simulated write failure")
            patch.setattr(storage, "put_epoch_position", fail_write)
            state.observe_epoch_history([(901, 10)], complete=True)
        assert state._epoch_progress()[:2] == (10, 10)
        assert storage.get_epoch_position() == ("10", "905")
        state.observe_epoch(10, 911)
        assert storage.get_epoch_position() == ("10", "901")
    finally:
        storage.close()


def test_no_epochs_returns_all_none() -> None:
    s = State()
    assert s._epoch_progress() == (None, None, None, None)


def test_single_epoch_no_typical() -> None:
    """Only one epoch known — no closed sample of any kind, typical=None."""
    s = State()
    s.observe_epoch(epoch=558, seq_num=27_854_966)
    s.observe_epoch(epoch=558, seq_num=27_900_000)
    cur, blocks_in, typical, _ = s._epoch_progress()
    assert cur == 558
    assert blocks_in == 27_900_000 - 27_854_966 + 1
    assert typical is None


def test_two_epochs_oldest_partial_no_bracketed() -> None:
    """557 → 558 with 558 current: 557 has no predecessor in map, so it
    is NOT bracketed. typical must stay None — the 557 span we observed
    is the tail-only fragment from journal-since-Nh, not a real epoch
    length."""
    s = State()
    # Partial 557: only saw last 22.5K blocks (real epoch ~50K).
    s.observe_epoch(epoch=557, seq_num=27_832_407)
    s.observe_epoch(epoch=557, seq_num=27_854_965)
    # Current 558.
    s.observe_epoch(epoch=558, seq_num=27_854_966)
    s.observe_epoch(epoch=558, seq_num=27_902_438)
    cur, blocks_in, typical, _ = s._epoch_progress()
    assert cur == 558
    assert blocks_in == 27_902_438 - 27_854_966 + 1
    assert typical is None, "557 is not bracketed (no predecessor) → must be excluded"


def test_three_epochs_middle_is_bracketed() -> None:
    """556 → 557 → 558 with 558 current: 557 is fully bracketed (556
    and 558 both in map), so its size is the median."""
    s = State()
    # Partial 556 (oldest, no predecessor in map): excluded.
    s.observe_epoch(epoch=556, seq_num=27_810_000)
    s.observe_epoch(epoch=556, seq_num=27_832_406)
    # Bracketed 557: real boundaries on both sides.
    s.observe_epoch(epoch=557, seq_num=27_832_407)
    s.observe_epoch(epoch=557, seq_num=27_882_448)  # ~50,042 blocks
    # Current 558.
    s.observe_epoch(epoch=558, seq_num=27_882_449)
    s.observe_epoch(epoch=558, seq_num=27_900_000)
    cur, blocks_in, typical, _ = s._epoch_progress()
    assert cur == 558
    assert typical == 27_882_448 - 27_832_407 + 1  # exact length of 557
    assert typical == 50_042


def test_multiple_bracketed_uses_median() -> None:
    """Four sequential closed epochs around current — two are bracketed,
    median picks the larger when both sizes differ."""
    s = State()
    sizes = {
        555: (27_750_000, 27_799_999),
        556: (27_800_000, 27_849_876),  # bracketed (555+557 in map)
        557: (27_849_877, 27_900_000),  # bracketed (556+558 in map)
        558: (27_900_001, 27_910_000),  # current
    }
    for ep, (lo, hi) in sizes.items():
        s.observe_epoch(epoch=ep, seq_num=lo)
        s.observe_epoch(epoch=ep, seq_num=hi)
    cur, blocks_in, typical, _ = s._epoch_progress()
    assert cur == 558
    # Bracketed: 556 (49,877) and 557 (50,124). Median index = 1 (sorted).
    assert typical == 50_124


def test_carried_typical_length_used_when_no_bracketed_yet() -> None:
    """Just after a service restart that crossed an epoch boundary: only
    the brand-new epoch is observed, no bracketing possible. Live
    typical would be None — fall back to the carried value persisted by
    the previous run, so the dashboard's progress bar isn't blank for
    the duration of the journal backfill."""
    s = State()
    s._carried_typical_length = 50_042  # set by bootstrap_carried_epoch_length()
    s.observe_epoch(epoch=589, seq_num=29_445_000)
    s.observe_epoch(epoch=589, seq_num=29_445_185)
    cur, blocks_in, typical, _ = s._epoch_progress()
    assert cur == 589
    assert blocks_in == 186
    assert typical == 50_042  # carried, not None


def test_live_bracketed_overrides_carried() -> None:
    """Once a fresh bracketed observation arrives (e.g. after the
    journal backfill or a live rollover), it takes precedence over the
    carried value silently — operators always see the most accurate
    current estimate."""
    s = State()
    s._carried_typical_length = 49_000  # stale-ish from previous run
    # Fresh map with a bracketed epoch.
    s.observe_epoch(epoch=556, seq_num=27_800_000)
    s.observe_epoch(epoch=557, seq_num=27_849_877)
    s.observe_epoch(epoch=557, seq_num=27_900_000)  # 50,124 blocks
    s.observe_epoch(epoch=558, seq_num=27_900_001)
    cur, blocks_in, typical, _ = s._epoch_progress()
    assert typical == 50_124  # live, not carried


def test_observe_epoch_persists_typical_to_meta() -> None:
    """When a fresh bracketed observation produces a new typical, it
    must be written to the storage meta table so the next service
    restart can carry it forward. Current-epoch + first_seq are also
    persisted on every new (epoch, first_seq) pair — they don't depend
    on bracketing."""
    from unittest.mock import MagicMock

    storage = MagicMock()
    storage.get_meta.return_value = None
    s = State(storage=storage)
    # Single epoch — no bracketing, but current_epoch + first_seq are
    # still persisted (they're independent of typical_length).
    s.observe_epoch(epoch=556, seq_num=27_800_000)
    storage.put_meta.assert_not_called()  # no bracketing yet
    storage.put_epoch_position.assert_called_once_with(556, 27_800_000)
    # Add bracketing context.
    s.observe_epoch(epoch=556, seq_num=27_849_876)
    s.observe_epoch(epoch=557, seq_num=27_849_877)
    s.observe_epoch(epoch=557, seq_num=27_900_000)
    s.observe_epoch(epoch=558, seq_num=27_900_001)
    # On the 558 observation, 557 became bracketed — typical=50,124
    # should have been persisted.
    written = [
        (c.args[0], c.args[1]) for c in storage.put_meta.call_args_list
    ]
    assert ("epoch_typical_length", "50124") in written


def test_bootstrap_carried_epoch_length_loads_from_meta() -> None:
    """bootstrap_carried_epoch_length reads the meta values and primes
    the carry fields so the first snapshot after restart already has
    an estimate to render against."""
    from unittest.mock import MagicMock

    storage = MagicMock()
    storage.get_meta.return_value = "50042"
    storage.get_epoch_position.return_value = ("589", "29404927")
    s = State(storage=storage)
    assert s._carried_typical_length is None
    s.bootstrap_carried_epoch_length()
    assert s._carried_typical_length == 50_042
    assert s._carried_current_epoch == 589
    assert s._carried_current_first_seq == 29_404_927

    # All meta missing → no-op on each field.
    storage.get_meta.return_value = None
    storage.get_epoch_position.return_value = (None, None)
    s2 = State(storage=storage)
    s2.bootstrap_carried_epoch_length()
    assert s2._carried_typical_length is None
    assert s2._carried_current_epoch is None
    assert s2._carried_current_first_seq is None

    # Garbage values → no-op (don't crash, don't poison).
    storage.get_meta.return_value = "not-an-int"
    storage.get_epoch_position.return_value = ("not-an-int", "not-an-int")
    s3 = State(storage=storage)
    s3.bootstrap_carried_epoch_length()
    assert s3._carried_typical_length is None
    assert s3._carried_current_epoch is None


def test_carried_first_seq_used_on_first_observation() -> None:
    """After restart, when the live probe's first sample matches the
    carried current_epoch, blocks_in is computed against the carried
    first_seq — not the just-sampled seq. Without this, the dashboard
    reads as ~1 block_in for the duration of the journal backfill."""
    s = State()
    s._carried_current_epoch = 589
    s._carried_current_first_seq = 29_404_927
    # Live probe returns the current latest seq.
    s.observe_epoch(epoch=589, seq_num=29_452_500)
    cur, blocks_in, _, _ = s._epoch_progress()
    assert cur == 589
    assert blocks_in == 29_452_500 - 29_404_927 + 1


def test_carried_first_seq_ignored_when_epoch_differs() -> None:
    """If we restarted across an epoch boundary, the carried
    (epoch=588, first_seq=...) shouldn't apply to the new epoch=589.
    Live probe must drive _epochs[589] from the just-sampled seq."""
    s = State()
    s._carried_current_epoch = 588  # stale
    s._carried_current_first_seq = 27_900_000
    s.observe_epoch(epoch=589, seq_num=29_452_500)
    cur, blocks_in, _, _ = s._epoch_progress()
    assert cur == 589
    assert blocks_in == 1  # fresh, ignoring stale carry


def test_observe_epoch_persists_current_epoch_and_first_seq() -> None:
    """In addition to typical_length, observe_epoch must persist the
    current epoch number and its first_seq so the next restart can
    carry them forward."""
    from unittest.mock import MagicMock

    storage = MagicMock()
    storage.get_meta.return_value = None
    s = State(storage=storage)
    s.observe_epoch(epoch=589, seq_num=29_404_927)
    s.observe_epoch(epoch=589, seq_num=29_452_500)
    storage.put_epoch_position.assert_called_once_with(589, 29_404_927)


def test_eta_requires_live_epoch_progress_even_when_execution_continues(monkeypatch):
    from monad_ops.parser import ExecBlock

    now = 1700000000
    monkeypatch.setattr("monad_ops.state.time.time", lambda: now)
    state = State()
    state.observe_epoch_history([(100, 1), (101, 2), (200, 2), (201, 3)], complete=True)

    def advance_head(first):
        for i in range(60):
            state.add_block(ExecBlock(
                block_number=first + i, timestamp_ms=(now - 59 + i) * 1000, block_id="x",
                tx_count=0, retried=0, retry_pct=0, state_reset_us=0, tx_exec_us=0,
                commit_us=0, total_us=0, tps_effective=0, tps_avg=0, gas_used=0,
                gas_per_sec_effective=0, gas_per_sec_avg=0, active_chunks=0, storage_cache_size=0,
            ))

    advance_head(143)
    assert state.snapshot().epoch_eta_sec is None
    state.observe_epoch(3, 202, checked_ms=now * 1000)
    assert state.snapshot().epoch_eta_sec is None
    state.observe_epoch(3, 203, checked_ms=now * 1000)
    assert state.snapshot().epoch_eta_sec == 97
    now += 61
    advance_head(203)
    state.observe_epoch(3, 203, checked_ms=now * 1000)
    assert state.snapshot().epoch_eta_sec is None
    state.observe_epoch(3, 201)  # fast seed
    state.observe_epoch_history([(240, 3)], complete=True)
    stale = state.snapshot()
    assert stale.blocks_per_sec_1m == 1
    assert (stale.epoch_number, stale.epoch_blocks_in, stale.epoch_eta_sec) == (3, 40, None)
    state.observe_epoch(3, 262, checked_ms=now * 1000)
    assert state.snapshot().epoch_eta_sec == 38
