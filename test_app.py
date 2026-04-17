import pytest
import json
from app import app


@pytest.fixture
def client():
    app.config["TESTING"] = True
    with app.test_client() as client:
        yield client


def test_health_endpoint(client):
    response = client.get("/health")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["status"] == "UP"
    assert data["service"] == "analytics-pipeline"


def test_single_event_valid(client):
    event = {
        "event_type": "page_view",
        "timestamp": "2026-04-17T10:30:00Z",
        "user_id": "user123"
    }
    response = client.post("/api/v1/events",
                          data=json.dumps(event),
                          content_type="application/json")
    assert response.status_code == 201
    data = json.loads(response.data)
    assert "event_id" in data
    assert data["event_type"] == "page_view"
    assert "processed_at" in data


def test_single_event_missing_fields(client):
    event = {"event_type": "page_view"}
    response = client.post("/api/v1/events",
                          data=json.dumps(event),
                          content_type="application/json")
    assert response.status_code == 400
    data = json.loads(response.data)
    assert "error" in data


def test_batch_events_valid(client):
    batch = {
        "events": [
            {
                "event_type": "click",
                "timestamp": "2026-04-17T10:30:00Z",
                "user_id": "user456"
            },
            {
                "event_type": "scroll",
                "timestamp": "2026-04-17T10:31:00Z",
                "user_id": "user789"
            }
        ]
    }
    response = client.post("/api/v1/events/batch",
                          data=json.dumps(batch),
                          content_type="application/json")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["processed"] == 2
    assert data["errors"] == 0
    assert len(data["results"]) == 2
    assert all(r["status"] == "ok" for r in data["results"])
    assert all("event_id" in r for r in data["results"])


def test_batch_events_missing_fields(client):
    batch = {
        "events": [
            {"event_type": "click", "user_id": "user123"},
            {
                "event_type": "scroll",
                "timestamp": "2026-04-17T10:31:00Z",
                "user_id": "user789"
            }
        ]
    }
    response = client.post("/api/v1/events/batch",
                          data=json.dumps(batch),
                          content_type="application/json")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["processed"] == 1
    assert data["errors"] == 1


def test_batch_events_invalid_structure(client):
    batch = {"events": "not a list"}
    response = client.post("/api/v1/events/batch",
                          data=json.dumps(batch),
                          content_type="application/json")
    assert response.status_code == 400


def test_analytics_summary(client):
    response = client.get("/api/v1/analytics/summary")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert "total_events" in data
    assert "processed_count" in data
    assert "event_types" in data
