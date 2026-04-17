"""Tests for Analytics Pipeline Service"""
import pytest
import json
from app import app, events_buffer, processed_count


@pytest.fixture
def client():
    app.config["TESTING"] = True
    with app.test_client() as client:
        yield client


@pytest.fixture(autouse=True)
def reset_state():
    """Reset global state before each test"""
    events_buffer.clear()
    yield


def test_health_check(client):
    response = client.get("/health")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["status"] == "UP"
    assert data["service"] == "analytics-pipeline"


def test_query_events_empty(client):
    response = client.get("/api/v1/events")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["events"] == []
    assert data["total"] == 0
    assert data["has_more"] is False


def test_query_events_with_data(client):
    events_buffer.extend([
        {"event_id": "EVT-001", "event_type": "page_view", "user_id": "user1"},
        {"event_id": "EVT-002", "event_type": "click", "user_id": "user2"},
        {"event_id": "EVT-003", "event_type": "page_view", "user_id": "user3"},
    ])
    
    response = client.get("/api/v1/events")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data["events"]) == 3
    assert data["total"] == 3


def test_query_events_filter_by_event_type(client):
    events_buffer.extend([
        {"event_id": "EVT-001", "event_type": "page_view", "user_id": "user1"},
        {"event_id": "EVT-002", "event_type": "click", "user_id": "user2"},
        {"event_id": "EVT-003", "event_type": "page_view", "user_id": "user3"},
    ])
    
    response = client.get("/api/v1/events?event_type=page_view")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data["events"]) == 2
    assert data["total"] == 2
    assert all(e["event_type"] == "page_view" for e in data["events"])


def test_query_events_filter_by_user_id(client):
    events_buffer.extend([
        {"event_id": "EVT-001", "event_type": "page_view", "user_id": "user1"},
        {"event_id": "EVT-002", "event_type": "click", "user_id": "user2"},
        {"event_id": "EVT-003", "event_type": "page_view", "user_id": "user1"},
    ])
    
    response = client.get("/api/v1/events?user_id=user1")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data["events"]) == 2
    assert data["total"] == 2
    assert all(e["user_id"] == "user1" for e in data["events"])


def test_query_events_combined_filters(client):
    events_buffer.extend([
        {"event_id": "EVT-001", "event_type": "page_view", "user_id": "user1"},
        {"event_id": "EVT-002", "event_type": "click", "user_id": "user1"},
        {"event_id": "EVT-003", "event_type": "page_view", "user_id": "user2"},
    ])
    
    response = client.get("/api/v1/events?event_type=page_view&user_id=user1")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data["events"]) == 1
    assert data["events"][0]["event_id"] == "EVT-001"


def test_query_events_pagination(client):
    events_buffer.extend([
        {"event_id": f"EVT-{i:03d}", "event_type": "page_view", "user_id": "user1"}
        for i in range(1, 26)
    ])
    
    response = client.get("/api/v1/events?limit=10&offset=0")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data["events"]) == 10
    assert data["total"] == 25
    assert data["has_more"] is True
    assert data["events"][0]["event_id"] == "EVT-001"
    
    response = client.get("/api/v1/events?limit=10&offset=10")
    data = json.loads(response.data)
    assert len(data["events"]) == 10
    assert data["events"][0]["event_id"] == "EVT-011"
    
    response = client.get("/api/v1/events?limit=10&offset=20")
    data = json.loads(response.data)
    assert len(data["events"]) == 5
    assert data["has_more"] is False


def test_query_events_invalid_limit(client):
    response = client.get("/api/v1/events?limit=invalid")
    assert response.status_code == 400
    data = json.loads(response.data)
    assert "must be integers" in data["error"]


def test_query_events_limit_out_of_range(client):
    response = client.get("/api/v1/events?limit=5000")
    assert response.status_code == 400
    data = json.loads(response.data)
    assert "between 1 and 1000" in data["error"]


def test_query_events_negative_offset(client):
    response = client.get("/api/v1/events?offset=-5")
    assert response.status_code == 400
    data = json.loads(response.data)
    assert "non-negative" in data["error"]
