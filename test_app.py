"""Tests for analytics-pipeline service."""
import pytest
import json
from app import app, events_buffer, processed_count
import time


@pytest.fixture
def client():
    app.config["TESTING"] = True
    with app.test_client() as client:
        yield client


@pytest.fixture
def admin_headers(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-admin-key")
    return {"X-Admin-Key": "test-admin-key"}


def test_health_endpoint(client):
    response = client.get("/health")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["status"] == "UP"
    assert data["service"] == "analytics-pipeline"


def test_drain_buffer_requires_auth(client, monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    response = client.post("/api/v1/admin/drain")
    assert response.status_code == 401


def test_drain_buffer_all(client, admin_headers, monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-admin-key")
    
    # Populate buffer with test events
    import app as app_module
    app_module.events_buffer = [
        {"event_id": "EVT-001", "processed_at": time.time() - 100},
        {"event_id": "EVT-002", "processed_at": time.time() - 50},
        {"event_id": "EVT-003", "processed_at": time.time() - 10},
    ]
    
    response = client.post("/api/v1/admin/drain", headers=admin_headers)
    assert response.status_code == 200
    
    data = json.loads(response.data)
    assert data["drained"] == 3
    assert data["remaining"] == 0
    assert data["initial_size"] == 3


def test_drain_buffer_with_max_age(client, admin_headers, monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-admin-key")
    
    import app as app_module
    current = time.time()
    app_module.events_buffer = [
        {"event_id": "EVT-001", "processed_at": current - 200},
        {"event_id": "EVT-002", "processed_at": current - 50},
        {"event_id": "EVT-003", "processed_at": current - 10},
    ]
    
    response = client.post("/api/v1/admin/drain?max_age_seconds=60", headers=admin_headers)
    assert response.status_code == 200
    
    data = json.loads(response.data)
    assert data["drained"] == 1
    assert data["remaining"] == 2


def test_drain_buffer_with_limit(client, admin_headers, monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-admin-key")
    
    import app as app_module
    app_module.events_buffer = [
        {"event_id": f"EVT-{i:03d}", "processed_at": time.time()}
        for i in range(10)
    ]
    
    response = client.post("/api/v1/admin/drain?limit=5", headers=admin_headers)
    assert response.status_code == 200
    
    data = json.loads(response.data)
    assert data["drained"] == 5
    assert data["remaining"] == 5
