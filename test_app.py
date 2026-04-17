"""Tests for analytics-pipeline service."""
import pytest
import json
import time
from app import app, event_queue, events_buffer


@pytest.fixture
def client():
    app.config['TESTING'] = True
    with app.test_client() as client:
        yield client


def test_health_endpoint(client):
    response = client.get('/health')
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data['status'] == 'UP'
    assert data['service'] == 'analytics-pipeline'
    assert 'queue_size' in data


def test_event_ingestion_async(client):
    """Test that event ingestion is non-blocking."""
    event = {
        "event_type": "page_view",
        "timestamp": "2026-04-17T10:00:00Z",
        "user_id": "user123"
    }
    
    start = time.time()
    response = client.post('/api/v1/events',
                          data=json.dumps(event),
                          content_type='application/json')
    elapsed = time.time() - start
    
    assert response.status_code == 202
    assert elapsed < 0.1, f"Response took {elapsed}s, should be < 100ms"
    data = json.loads(response.data)
    assert data['status'] == 'accepted'


def test_batch_ingestion_performance(client):
    """Test batch ingestion is fast."""
    events = [{
        "event_type": "click",
        "timestamp": "2026-04-17T10:00:00Z",
        "user_id": f"user{i}"
    } for i in range(100)]
    
    start = time.time()
    response = client.post('/api/v1/events/batch',
                          data=json.dumps({"events": events}),
                          content_type='application/json')
    elapsed = time.time() - start
    
    assert response.status_code == 202
    assert elapsed < 0.5, f"Batch took {elapsed}s, should be < 500ms"
    data = json.loads(response.data)
    assert data['accepted'] == 100


def test_summary_caching(client):
    """Test that summary endpoint uses caching."""
    response1 = client.get('/api/v1/analytics/summary')
    start = time.time()
    response2 = client.get('/api/v1/analytics/summary')
    elapsed = time.time() - start
    
    assert response1.status_code == 200
    assert response2.status_code == 200
    assert elapsed < 0.01, "Cached response should be < 10ms"


def test_buffer_limit():
    """Test that buffer respects max size."""
    assert events_buffer.maxlen == 10000, "Buffer should have max size of 10k"


def test_invalid_event(client):
    response = client.post('/api/v1/events',
                          data=json.dumps({"invalid": "data"}),
                          content_type='application/json')
    assert response.status_code == 400