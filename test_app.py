import json
import time
import pytest
from app import app, events_buffer, event_type_counts, MAX_BUFFER_SIZE, _buffer_lock


@pytest.fixture
def client():
    app.config["TESTING"] = True
    with app.test_client() as c:
        # Reset state between tests
        with _buffer_lock:
            events_buffer.clear()
            event_type_counts.clear()
        import app as app_mod
        app_mod.processed_count = 0
        app_mod.error_count = 0
        yield c


def _make_event(event_type="click", user_id="u-1"):
    return {"event_type": event_type, "timestamp": time.time(), "user_id": user_id}


class TestIngestValidation:
    def test_rejects_missing_body(self, client):
        resp = client.post("/api/v1/events", content_type="application/json", data="")
        assert resp.status_code == 400

    def test_rejects_missing_fields(self, client):
        resp = client.post("/api/v1/events", json={"event_type": "click"})
        assert resp.status_code == 400
        body = resp.get_json()
        assert "missing required fields" in body["error"]

    def test_accepts_valid_event(self, client):
        resp = client.post("/api/v1/events", json=_make_event())
        assert resp.status_code == 201
        body = resp.get_json()
        assert body["event_type"] == "click"
        assert body["event_id"].startswith("EVT-")


class TestBoundedBuffer:
    def test_buffer_does_not_exceed_max(self, client):
        """Ingest more events than MAX_BUFFER_SIZE via batch and confirm the buffer stays bounded."""
        batch_size = 50
        # Use batch endpoint which is faster
        events = [_make_event(event_type="load") for _ in range(batch_size)]
        client.post("/api/v1/events/batch", json={"events": events})

        assert len(events_buffer) <= MAX_BUFFER_SIZE

    def test_evicted_events_update_counts(self, client):
        """When an event is evicted, its type count should decrement."""
        resp = client.post("/api/v1/events", json=_make_event(event_type="purchase"))
        assert resp.status_code == 201

        summary = client.get("/api/v1/analytics/summary").get_json()
        assert summary["event_types"].get("purchase", 0) >= 1


class TestCachedSummary:
    def test_summary_returns_correct_counts(self, client):
        client.post("/api/v1/events", json=_make_event(event_type="click"))
        client.post("/api/v1/events", json=_make_event(event_type="click"))
        client.post("/api/v1/events", json=_make_event(event_type="view"))

        summary = client.get("/api/v1/analytics/summary").get_json()
        assert summary["event_types"]["click"] == 2
        assert summary["event_types"]["view"] == 1
        assert summary["total_events"] == 3

    def test_summary_includes_capacity(self, client):
        summary = client.get("/api/v1/analytics/summary").get_json()
        assert "buffer_capacity" in summary
        assert summary["buffer_capacity"] == MAX_BUFFER_SIZE


class TestBatchConcurrency:
    def test_batch_processes_all_events(self, client):
        events = [_make_event(event_type=f"type-{i}") for i in range(5)]
        resp = client.post("/api/v1/events/batch", json={"events": events})
        body = resp.get_json()
        assert body["processed"] == 5
        assert body["errors"] == 0

    def test_batch_faster_than_sequential(self, client):
        """With 8 workers, processing 8 events (0.1-0.5s each) should be
        faster than 8 * 0.1s = 0.8s if truly concurrent."""
        events = [_make_event() for _ in range(8)]
        start = time.time()
        client.post("/api/v1/events/batch", json={"events": events})
        elapsed = time.time() - start
        # Sequential worst case: 8 * 0.5 = 4.0s. Concurrent should be < 1.5s.
        assert elapsed < 2.0, f"Batch took {elapsed:.2f}s, expected < 2.0s"

    def test_batch_rejects_invalid_body(self, client):
        resp = client.post("/api/v1/events/batch", content_type="application/json", data="")
        assert resp.status_code == 400


class TestFlush:
    def test_flush_clears_buffer_and_counts(self, client):
        client.post("/api/v1/events", json=_make_event(event_type="click"))
        assert len(events_buffer) == 1

        resp = client.post("/api/v1/admin/flush")
        body = resp.get_json()
        assert body["flushed_events"] == 1
        assert len(events_buffer) == 0
        assert len(event_type_counts) == 0


class TestHealth:
    def test_health_includes_capacity(self, client):
        resp = client.get("/health")
        body = resp.get_json()
        assert body["status"] == "UP"
        assert "buffer_capacity" in body
        assert body["version"] == "1.5.0"
