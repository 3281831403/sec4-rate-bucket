"""Sliding-window rate bucket helpers.

A store is a caller-owned mapping.  A policy is a plain mapping carrying a
quota and a window length in seconds.  Entries are plain dictionaries so that
callers can inspect and persist them.

All bucket state lives in the caller's store, keyed by the bucket key, so the
quota survives a process restart as soon as the caller persists the store.
"""

from __future__ import annotations

import math
from typing import Any

# Fields that make up a bucket entry.  Kept as plain data so the store can be
# serialised by the caller.
_ENTRY_DEFAULTS: dict[str, Any] = {
    "key": "",
    "quota": 0,
    "window": 0.0,
    "events": [],
    "window_start": None,
}


def _escape(part: Any) -> str:
    """Escape a key component so ``:`` joining stays injective."""
    text = str(part)
    return text.replace("\\", "\\\\").replace(":", "\\:")


def build_key(tenant: str, subject: str, route: str) -> str:
    """Return the bucket key for the supplied identity and route.

    Tenant and subject are both part of the key, so two tenants sharing a
    machine, or two subjects within one tenant, never share a quota.
    """
    return ":".join((_escape(tenant), _escape(subject), _escape(route)))


def _policy_numbers(policy: dict[str, Any], entry: dict[str, Any]) -> tuple[int, float]:
    """Read quota and window from policy, falling back to the stored entry."""
    raw_quota = policy.get("quota", entry.get("quota", 0))
    raw_window = policy.get("window", entry.get("window", 0.0))
    try:
        quota = int(raw_quota or 0)
    except (TypeError, ValueError):
        quota = 0
    try:
        window = float(raw_window or 0)
    except (TypeError, ValueError):
        window = 0.0
    return quota, window


def _prune(entry: dict[str, Any], now: float, window: float) -> None:
    """Drop events that have fallen out of the sliding window ending at now."""
    events = entry.get("events")
    if not isinstance(events, list):
        events = []
    # An event at exactly now - window has just expired, which keeps the
    # retry_after boundary (oldest + window) consistent with admission.
    cutoff = float(now) - window
    kept = [float(ts) for ts in events if float(ts) > cutoff]
    kept.sort()
    entry["events"] = kept
    entry["window_start"] = kept[0] if kept else None


def load_quota(
    store: dict[str, Any], key: str, policy: dict[str, Any]
) -> dict[str, Any]:
    """Load the bucket entry for key and refresh it from policy.

    The entry is owned by *store*; the same dictionary is returned on every
    call for the same store/key pair and is persisted with the store.
    """
    entry = store.get(key)
    if not isinstance(entry, dict):
        entry = {
            "key": key,
            "quota": 0,
            "window": 0.0,
            "events": [],
            "window_start": None,
        }
    for field, default in _ENTRY_DEFAULTS.items():
        entry.setdefault(field, list(default) if isinstance(default, list) else default)
    if not isinstance(entry.get("events"), list):
        entry["events"] = []
    entry["key"] = key
    entry["quota"] = int(policy.get("quota", 0) or 0)
    entry["window"] = float(policy.get("window", 0) or 0)
    store[key] = entry
    entry["remaining"] = max(0, entry["quota"] - len(entry["events"]))
    return entry


def check_window(
    entry: dict[str, Any], now: float, policy: dict[str, Any]
) -> bool:
    """Return whether the entry may admit one more request at now.

    The window slides: only events inside ``(now - window, now]`` count, and
    events age out one by one instead of the whole bucket resetting.
    """
    quota, window = _policy_numbers(policy, entry)
    if window <= 0:
        # A non-positive window disables the window restriction entirely.
        return True
    _prune(entry, now, window)
    return len(entry["events"]) < quota


def retry_after(
    entry: dict[str, Any], now: float, policy: dict[str, Any]
) -> int:
    """Return seconds to wait before the next admission could succeed."""
    quota, window = _policy_numbers(policy, entry)
    if window <= 0:
        return 0
    _prune(entry, now, window)
    events = entry["events"]
    if quota <= 0:
        # No quota means no admission is possible; report a full window.
        return max(1, int(math.ceil(window)))
    if len(events) < quota:
        return 0
    # Enough events must age out to bring the count below the quota.  The
    # event that has to expire is at index len(events) - quota.
    blocking = events[len(events) - quota]
    wait = max(1, int(math.ceil(float(blocking) + window - float(now))))
    # Guard against binary-float rounding: ensure that a client arriving at
    # now + wait really sees blocking as expired, using the same expression
    # the admission check uses (event <= now - window means expired).
    while float(now) + wait - window < blocking:
        wait += 1
    return wait


def allowe(
    store: dict[str, Any], key: str, now: float, policy: dict[str, Any]
) -> dict[str, Any]:
    """Attempt one admission for key at now."""
    entry = load_quota(store, key, policy)
    quota, window = _policy_numbers(policy, entry)
    if check_window(entry, now, policy):
        entry["events"].append(float(now))
        entry["events"].sort()
        entry["window_start"] = entry["events"][0]
        entry["remaining"] = max(0, quota - len(entry["events"]))
        return {
            "allowed": True,
            "key": key,
            "remaining": entry["remaining"],
            "retry_after": 0,
        }
    entry["remaining"] = 0
    return {
        "allowed": False,
        "key": key,
        "remaining": 0,
        "retry_after": retry_after(entry, now, policy),
    }


def check_isolation(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Return True when two entries have no shared bucket state."""
    if not isinstance(a, dict) or not isinstance(b, dict):
        return False
    return (
        a is not b
        and a.get("key") != b.get("key")
        and a.get("events") is not b.get("events")
    )


def validate_policy(policy: dict[str, Any]) -> list[str]:
    """Return a list of policy problems, empty when the policy is usable."""
    issues: list[str] = []
    if not isinstance(policy, dict):
        return ["policy is not a mapping"]
    try:
        quota = int(policy.get("quota", 0) or 0)
    except (TypeError, ValueError):
        quota = 0
    try:
        window = float(policy.get("window", 0) or 0)
    except (TypeError, ValueError):
        window = 0.0
    if quota <= 0:
        issues.append("quota is empty")
    if window <= 0:
        issues.append("window must be positive")
    return issues


def limit_batch(
    requests: list[dict[str, Any]], store: dict[str, Any], now: float
) -> dict[str, dict[str, Any]]:
    """Evaluate a batch of requests and return results keyed by key.

    Every request is admitted against its own key's bucket; one key's quota
    never drains another key's budget.
    """
    results: dict[str, dict[str, Any]] = {}
    for request in requests:
        key = request.get("key", "")
        policy = request.get("policy") or {}
        results[key] = allowe(store, key, now, policy)
    return results
