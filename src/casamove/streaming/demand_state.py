"""Deterministic event-time demand state; no wall clock or future labels."""

from __future__ import annotations

from collections import Counter
from copy import deepcopy

SLOT_SECONDS = 1800
HISTORY_SLOTS = 336


def initial_state(start: int) -> dict:
    if start % SLOT_SECONDS:
        raise ValueError("Stream start must align with a 30-minute UTC slot")
    return {"next_slot": start, "max_event_time": None, "pending": {}, "history": []}


def advance(state, events, codes, *, start, end, lateness, max_pending):
    """Accept a batch against the previous frontier, then close complete slots.

    Pending trip IDs are retained until their slot closes. Replays of closed slots
    are rejected as late. All arrivals in one batch share the previous frontier,
    so the result does not depend on iteration order within a Kafka micro-batch.
    """
    if lateness < 0 or max_pending < 1:
        raise ValueError("Invalid lateness or pending-event limit")
    result = deepcopy(state)
    counts = Counter()
    for event in events:
        counts["input"] += 1
        reason = event.get("reason")
        timestamp = event.get("event_timestamp")
        zone = event.get("zone_id")
        trip_id = event.get("trip_id")
        if not reason:
            if not isinstance(trip_id, str) or not trip_id.strip():
                reason = "invalid_trip_id"
            elif not isinstance(timestamp, int) or not start <= timestamp < end:
                reason = "outside_stream_period"
            elif zone not in codes:
                reason = "unknown_zone"
            elif timestamp < result["next_slot"]:
                reason = "late_event"
            elif trip_id in result["pending"]:
                reason = "duplicate_trip_id"
        if reason:
            counts[reason] += 1
            continue
        result["pending"][trip_id] = [timestamp, zone]
        if len(result["pending"]) > max_pending:
            raise ValueError("Pending-event limit exceeded; reduce lateness or increase capacity")
        maximum = result["max_event_time"]
        result["max_event_time"] = timestamp if maximum is None else max(maximum, timestamp)
        counts["accepted"] += 1

    maximum = result["max_event_time"]
    watermark = maximum - lateness if maximum is not None else start
    frontier = max(result["next_slot"], (watermark // SLOT_SECONDS) * SLOT_SECONDS)
    demand = Counter(
        (timestamp // SLOT_SECONDS * SLOT_SECONDS, zone)
        for timestamp, zone in result["pending"].values()
        if timestamp < frontier
    )
    closed = [
        [slot, zone, demand[(slot, zone)]]
        for slot in range(result["next_slot"], frontier, SLOT_SECONDS)
        for zone in sorted(codes)
    ]
    # Keep exactly the preceding week for the next batch's lag_336.
    grid = result["history"] + closed
    result["history"] = [row for row in grid if row[0] >= frontier - HISTORY_SLOTS * SLOT_SECONDS]
    result["pending"] = {
        key: value for key, value in result["pending"].items() if value[0] >= frontier
    }
    result["next_slot"] = frontier
    metrics = dict(counts)
    metrics.update(watermark=watermark, closed_slots=len(closed) // len(codes),
                   pending_events=len(result["pending"]))
    metrics["rejection_rates"] = {
        key: value / counts["input"] for key, value in counts.items()
        if key not in ("input", "accepted")
    }
    return result, grid, closed, metrics
