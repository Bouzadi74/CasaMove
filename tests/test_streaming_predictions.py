from copy import deepcopy

import pytest

from casamove.streaming.demand_state import advance, initial_state
from casamove.streaming.predict_demand import restore_or_prepare


def event(key, time, zone="a", reason=None):
    return {"trip_id": key, "event_timestamp": time, "zone_id": zone, "reason": reason}


def step(state, events, **kwargs):
    return advance(state, events, {"a", "b"}, start=0, end=1000000,
                   lateness=300, max_pending=kwargs.get("max_pending", 1000))


def test_zero_grid_duplicates_watermark_and_late_arrivals_survive_restart():
    initial = initial_state(0)
    events = [event("one", 10), event("one", 10), event("two", 1900), event("three", 3900),
              event("invalid", 100000, reason="missing_data")]
    state, _, closed, metrics = step(initial, events)
    assert initial == initial_state(0)  # A failed batch cannot corrupt the last snapshot.
    assert closed == [[0, "a", 1], [0, "b", 0], [1800, "a", 1], [1800, "b", 0]]
    assert metrics["duplicate_trip_id"] == 1 and metrics["missing_data"] == 1
    assert metrics["rejection_rates"]["missing_data"] == 1 / 5
    assert state["next_slot"] == 3600 and state["pending"] == {"three": [3900, "a"]}
    restarted = deepcopy(state)
    newer, _, closed, metrics = step(restarted, [event("late", 50), event("three", 3900),
                                               event("four", 3800), event("five", 5700)])
    assert closed == [[3600, "a", 2], [3600, "b", 0]]
    assert metrics["late_event"] == metrics["duplicate_trip_id"] == 1
    assert newer["next_slot"] == 5400


def test_batch_order_cannot_change_completion_and_invalid_future_cannot_advance_clock():
    events = [event("a", 10), event("b", 3900), event("c", 1900)]
    forward = step(initial_state(0), events)
    backward = step(initial_state(0), list(reversed(events)))
    assert forward == backward
    state, _, closed, metrics = step(initial_state(0), [event("bad", 2000000)])
    assert state["max_event_time"] is None and closed == []
    assert metrics["outside_stream_period"] == 1


def test_empty_input_does_not_close_slots_and_history_retains_a_full_week():
    state, _, _, _ = step(initial_state(0), [event("first", 10)])
    assert step(state, [])[0] == state
    state, grid, closed, _ = step(state, [event("later", 340 * 1800 + 300)])
    assert len(closed) == len(grid) == 340 * 2
    assert len(state["history"]) == 336 * 2
    assert state["history"][0][0] == 4 * 1800
    assert state["history"][-1][0] == 339 * 1800


def test_pending_overflow_fails_without_advancing_state():
    original = initial_state(0)
    with pytest.raises(ValueError, match="limit exceeded"):
        step(original, [event("a", 10), event("b", 20)], max_pending=1)
    assert original == initial_state(0)


class MemoryStore:
    def __init__(self):
        self.snapshots = {}

    def read(self, batch_id):
        return deepcopy(self.snapshots.get(batch_id))

    def save(self, batch_id, snapshot):
        self.snapshots[batch_id] = deepcopy(snapshot)


def test_crash_after_partial_sink_write_reuses_exact_outbox_without_recounting():
    store = MemoryStore()
    calls = []

    def prepare(previous):
        calls.append(previous)
        return {"state": {"count": 2}, "predictions": [("a", 1.25), ("b", 3.5)]}

    saved, replayed = restore_or_prepare(store, 0, "contract", prepare)
    assert not replayed
    sink = dict(saved["predictions"][:1])  # Simulate a crash after only the first upsert.
    recovered, replayed = restore_or_prepare(store, 0, "contract", prepare)
    sink.update(recovered["predictions"])
    assert replayed and recovered == saved and len(calls) == 1
    assert sink == {"a": 1.25, "b": 3.5}
    restore_or_prepare(store, 1, "contract", prepare)
    assert calls[-1]["state"] == {"count": 2}
    with pytest.raises(ValueError, match="contract changed"):
        restore_or_prepare(store, 1, "different-model", prepare)
    with pytest.raises(ValueError, match="Missing application state"):
        restore_or_prepare(store, 3, "contract", prepare)
