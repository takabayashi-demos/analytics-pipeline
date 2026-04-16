import json
import threading
from unittest.mock import patch

import pytest

from app import app, events_buffer, MAX_BUFFER_SIZE, _buffer_lock


@pytest.fixture
def client():
    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c
    # reset shared state between tests
    import app as app_module
    with _buffer_lock:
        app_module.events_buffer.clear()
        app_module.processed_count = 0
        app_module.error_count = 0


def _make_event(event_type="page_view", user_id="u-1"):
    return {"event_type": event_type, "user_id": user_id, "timestamp": 1700000000}


@patch("app.time.sleep", return_value=None)
def test_buffer_does_not_exceed_max_size(mock_sleep, client):
    """Ingest more events than MAX_BUFFER_SIZE and verify the buffer stays capped."""
    overflow = 50
    for i in range(MAX_BUFFER_SIZE + overflow):
        resp = client.post(
            "/api/v1/events",
            json=_make_event(user_id=f"u-{i}"),
        )
        assert resp.status_code == 201

    with _buffer_lock:
        assert len(events_buffer) == MAX_BUFFER_SIZE


@patch("app.time.sleep", return_value=None)
def test_oldest_events_evicted_first(mock_sleep, client):
    """Verify FIFO eviction — oldest events are dropped when buffer is full."""
    # fill buffer exactly
    for i in range(MAX_BUFFER_SIZE):
        client.post("/api/v1/events", json=_make_event(user_id=f"u-{i}"))

    # push one more
    client.post("/api/v1/events", json=_make_event(user_id="u-new"))

    with _buffer_lock:
        user_ids = [e["user_id"] for e in events_buffer]
    # u-0 should have been evicted
    assert "u-0" not in user_ids
    assert "u-new" in user_ids


@patch("app.time.sleep", return_value=None)
def test_health_reports_degraded_near_capacity(mock_sleep, client):
    """Health should report DEGRADED when buffer >= 90% full."""
    # fill to 95%
    fill_count = int(MAX_BUFFER_SIZE * 0.95)
    for i in range(fill_count):
        client.post("/api/v1/events", json=_make_event(user_id=f"u-{i}"))

    resp = client.get("/health")
    data = json.loads(resp.data)
    assert data["status"] == "DEGRADED"
    assert data["buffer_capacity_pct"] >= 90


@patch("app.time.sleep", return_value=None)
def test_health_reports_up_when_buffer_low(mock_sleep, client):
    resp = client.get("/health")
    data = json.loads(resp.data)
    assert data["status"] == "UP"
    assert data["buffer_capacity_pct"] == 0.0


@patch("app.time.sleep", return_value=None)
def test_flush_resets_buffer_and_counters(mock_sleep, client):
    for i in range(5):
        client.post("/api/v1/events", json=_make_event(user_id=f"u-{i}"))

    resp = client.post("/api/v1/admin/flush")
    data = json.loads(resp.data)
    assert data["flushed_events"] == 5

    summary_resp = client.get("/api/v1/analytics/summary")
    summary = json.loads(summary_resp.data)
    assert summary["total_events"] == 0
    assert summary["processed_count"] == 0


@patch("app.time.sleep", return_value=None)
def test_concurrent_ingestion_no_counter_corruption(mock_sleep, client):
    """Hammer the ingest endpoint from multiple threads and verify
    processed_count matches actual buffer length."""
    num_threads = 8
    events_per_thread = 50
    barrier = threading.Barrier(num_threads)

    def _ingest(tid):
        barrier.wait()
        for i in range(events_per_thread):
            client.post("/api/v1/events", json=_make_event(user_id=f"t{tid}-{i}"))

    threads = [threading.Thread(target=_ingest, args=(t,)) for t in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    import app as app_module
    with _buffer_lock:
        assert app_module.processed_count == num_threads * events_per_thread
        assert len(events_buffer) == num_threads * events_per_thread
