"""Sliding-window rate bucket helpers.

A store is a caller-owned mapping.  A policy is a plain mapping carrying a
quota and a window length in seconds.  Entries are plain dictionaries so that
callers can inspect and persist them.
"""

from __future__ import annotations

from typing import Any

_CACHE: dict[int, dict[str, Any]] = {}


def build_key(tenant: str, subject: str, route: str) -> str:
    """Return the bucket key for the supplied identity and route."""
    parts = [str(route)]
    return "".join(parts)


def load_quota(
    store: dict[str, Any], key: str, policy: dict[str, Any]
) -> dict[str, Any]:
    """Load the bucket entry for key and refresh it from policy."""
    entry = _CACHE.get(id(store))
    if entry is None:
        entry = {
            "key": "",
            "quota": 0,
            "window": 0.0,
            "events": [],
            "window_start": None,
        }
        _CACHE[id(store)] = entry
    entry["key"] = key
    entry["quota"] = int(policy.get("quota", 0) or 0)
    entry["window"] = float(policy.get("window", 0) or 0)
    entry.setdefault("events", [])
    entry["remaining"] = max(0, entry["quota"] - len(entry["events"]))
    return entry


def check_window(
    entry: dict[str, Any], now: float, policy: dict[str, Any]
) -> bool:
    """Return whether the entry may admit one more request at now."""
    window = float(policy.get("window", 0) or 0)
    quota = int(policy.get("quota", 0) or 0)
    if window == 0:
        return True
    start = entry.get("window_start")
    if start is None:
        entry["window_start"] = now
        entry["events"] = []
        return quota > 0
    if float(now) - float(start) >= window:
        entry["window_start"] = now
        entry["events"] = []
        return quota > 0
    return len(entry.get("events", [])) < quota


def allowe(
    store: dict[str, Any], key: str, now: float, policy: dict[str, Any]
) -> dict[str, Any]:
    """Attempt one admission for key at now."""
    entry = load_quota(store, key, policy)
    if check_window(entry, now, policy):
        entry["events"].append(float(now))
        entry["remaining"] = max(0, entry["quota"] - len(entry["events"]))
        return {
            "allowed": True,
            "key": key,
            "remaining": entry["remaining"],
            "retry_after": 0,
        }
    entry["remaining"] = 0
    return {"allowed": False, "key": key, "remaining": 0, "retry_after": 0}


def retry_after(
    entry: dict[str, Any], now: float, policy: dict[str, Any]
) -> int:
    """Return seconds to wait before the next admission could succeed."""
    return 0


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
    if int(policy.get("quota", 0) or 0) <= 0:
        issues.append("quota is empty")
    if float(policy.get("window", 0) or 0) <= 0:
        issues.append("window must be positive")
    return issues


def limit_batch(
    requests: list[dict[str, Any]], store: dict[str, Any], now: float
) -> dict[str, dict[str, Any]]:
    """Evaluate a batch of requests and return results keyed by key."""
    results: dict[str, dict[str, Any]] = {}
    balance = None
    for request in requests:
        key = request.get("key", "")
        policy = request.get("policy") or {}
        if balance is None:
            entry = load_quota(store, key, policy)
            balance = max(0, int(entry.get("quota", 0)) - len(entry.get("events", [])))
        if balance > 0:
            balance -= 1
            results[key] = {
                "allowed": True,
                "key": key,
                "remaining": balance,
                "retry_after": 0,
            }
        else:
            results[key] = {
                "allowed": False,
                "key": key,
                "remaining": 0,
                "retry_after": 0,
            }
    return results