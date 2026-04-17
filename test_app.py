"""Unit tests for analytics-pipeline service."""
import pytest
import json
from app import app as flask_app


@pytest.fixture
def app():
    flask_app.config.update({
        "TESTING": True,
    })
    yield flask_app


@pytest.fixture
def client(app):
    return app.test_client()


class TestHealthEndpoints:
    def test_health_check(self, client):
        response = client.get("/health")
        assert response.status_code == 200
        data = response.get_json()
        assert data["status"] == "UP"
        assert data["service"] == "analytics-pipeline"
        assert "buffer_size" in data

    def test_ready_check(self, client):
        response = client.get("/ready")
        assert response.status_code == 200
        data = response.get_json()
        assert data["status"] == "READY"


class TestEventIngestion:
    def test_ingest_single_event(self, client):
        event = {
            "event_type": "page_view",
            "timestamp": "2026-04-17T10:30:00Z",
            "user_id": "user-12345"
        }
        response = client.post(
            "/api/v1/events",
            data=json.dumps(event),
            content_type="application/json"
        )
        assert response.status_code == 201
        data = response.get_json()
        assert "event_id" in data
        assert data["event_type"] == "page_view"
        assert data["user_id"] == "user-12345"

    def test_ingest_event_missing_fields(self, client):
        event = {"event_type": "click"}
        response = client.post(
            "/api/v1/events",
            data=json.dumps(event),
            content_type="application/json"
        )
        assert response.status_code == 400
        data = response.get_json()
        assert "error" in data

    def test_ingest_event_invalid_json(self, client):
        response = client.post(
            "/api/v1/events",
            data="not json",
            content_type="application/json"
        )
        assert response.status_code == 400

    def test_ingest_batch_events(self, client):
        batch = {
            "events": [
                {"event_type": "click", "user_id": "u1", "timestamp": "2026-04-17T10:00:00Z"},
                {"event_type": "scroll", "user_id": "u2", "timestamp": "2026-04-17T10:01:00Z"},
            ]
        }
        response = client.post(
            "/api/v1/events/batch",
            data=json.dumps(batch),
            content_type="application/json"
        )
        assert response.status_code == 200
        data = response.get_json()
        assert data["processed"] == 2
        assert data["errors"] == 0


class TestAnalytics:
    def test_analytics_summary(self, client):
        response = client.get("/api/v1/analytics/summary")
        assert response.status_code == 200
        data = response.get_json()
        assert "total_events" in data
        assert "processed_count" in data
        assert "uptime_seconds" in data
        assert "event_types" in data
