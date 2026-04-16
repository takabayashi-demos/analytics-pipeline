import os
import pytest

os.environ["ADMIN_API_KEY"] = "test-secret-key"

from app import app


@pytest.fixture
def client():
    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c


def valid_event():
    return {"event_type": "page_view", "timestamp": "2026-04-15T00:00:00Z", "user_id": "u-123"}


class TestAdminAuth:
    def test_flush_without_key_returns_401(self, client):
        resp = client.post("/api/v1/admin/flush")
        assert resp.status_code == 401

    def test_flush_with_wrong_key_returns_401(self, client):
        resp = client.post("/api/v1/admin/flush", headers={"X-Admin-Key": "wrong"})
        assert resp.status_code == 401

    def test_flush_with_valid_key_returns_200(self, client):
        resp = client.post("/api/v1/admin/flush", headers={"X-Admin-Key": "test-secret-key"})
        assert resp.status_code == 200
        assert resp.get_json()["status"] == "buffer_cleared"

    def test_config_endpoint_removed(self, client):
        resp = client.get("/api/v1/admin/config")
        assert resp.status_code == 404


class TestInputValidation:
    def test_event_missing_body_returns_400(self, client):
        resp = client.post("/api/v1/events", data="not json", content_type="text/plain")
        assert resp.status_code == 400

    def test_event_missing_fields_returns_400(self, client):
        resp = client.post("/api/v1/events", json={"event_type": "click"})
        assert resp.status_code == 400
        assert "missing required fields" in resp.get_json()["error"]

    def test_event_valid_returns_201(self, client):
        resp = client.post("/api/v1/events", json=valid_event())
        assert resp.status_code == 201
        assert resp.get_json()["event_type"] == "page_view"

    def test_batch_invalid_json_returns_400(self, client):
        resp = client.post("/api/v1/events/batch", data="bad", content_type="text/plain")
        assert resp.status_code == 400

    def test_batch_valid_returns_200(self, client):
        resp = client.post("/api/v1/events/batch", json={"events": [valid_event()]})
        assert resp.status_code == 200
        assert resp.get_json()["processed"] == 1


class TestHealthEndpoints:
    def test_health_returns_up(self, client):
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.get_json()["status"] == "UP"

    def test_ready_returns_ready(self, client):
        resp = client.get("/ready")
        assert resp.status_code == 200
        assert resp.get_json()["status"] == "READY"
