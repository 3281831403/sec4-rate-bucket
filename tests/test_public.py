"""Public acceptance tests for the rate bucket."""

from rateb.limit import (
    allowe,
    build_key,
    check_window,
    limit_batch,
    load_quota,
)


def test_build_key_scopes_tenant_and_subject():
    one = build_key("tenant-a", "alice", "/v1/orders")
    two = build_key("tenant-b", "alice", "/v1/orders")
    three = build_key("tenant-a", "bob", "/v1/orders")

    assert len({one, two, three}) == 3


def test_load_quota_keeps_keys_independent():
    store = {}
    policy = {"quota": 2, "window": 60}
    first = build_key("acme", "alice", "/v1/orders")
    second = build_key("acme", "bob", "/v1/orders")

    assert allowe(store, first, 0, policy)["allowed"] is True

    entry = load_quota(store, second, policy)
    assert entry["quota"] == 2
    assert entry["window"] == 60
    assert entry["remaining"] == 2


def test_check_window_slides_with_time():
    store = {}
    policy = {"quota": 2, "window": 10}
    key = build_key("acme", "alice", "/v1/orders")

    assert allowe(store, key, 0, policy)["allowed"] is True
    assert allowe(store, key, 1, policy)["allowed"] is True
    assert allowe(store, key, 10.5, policy)["allowed"] is True

    entry = load_quota(store, key, policy)
    assert check_window(entry, 10.6, policy) is False


def test_allowe_returns_retry_after_when_limited():
    store = {}
    policy = {"quota": 1, "window": 30}
    key = build_key("acme", "alice", "/v1/orders")

    assert allowe(store, key, 0, policy)["allowed"] is True

    denied = allowe(store, key, 10, policy)
    assert denied["allowed"] is False
    assert denied["retry_after"] == 20


def test_limit_batch_handles_two_keys_independently():
    store = {}
    policy = {"quota": 1, "window": 60}
    first = build_key("acme", "alice", "/v1/orders")
    second = build_key("acme", "bob", "/v1/orders")

    results = limit_batch(
        [
            {"key": first, "policy": policy},
            {"key": second, "policy": policy},
        ],
        store,
        0,
    )

    assert results[first]["allowed"] is True
    assert results[second]["allowed"] is True