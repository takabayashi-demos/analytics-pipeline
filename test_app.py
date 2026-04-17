"""Test suite for analytics-pipeline service"""
import pytest
import json
import time
import threading
from app import app, events_buffer, event_queue, BUFFER_LIMIT


@pytest.fixture
def client():
    app.config['TESTING'] = True
    with app.test_client() as client:
        yield client


def test_health_endpoint(client):
    """Test health check returns proper status."""
    response = client.get('/health')
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data['status'] == 'UP'
    assert 'queue_depth' in data


def test_event_ingestion_async(client):
    """Test event ingestion returns quickly (async processing)."""
    event = {
        "event_type": "page_view",
        "timestamp": int(time.time()),
        "user_id": "user123"
    }
    
    start = time.time()
    response = client.post('/api/v1/events',
                          data=json.dumps(event),
                          content_type='application/json')
    duration = time.time() - start
    
    assert response.status_code == 202
    assert duration < 0.1, "Event ingestion should be non-blocking (<100ms)"
    data = json.loads(response.data)
    assert data['status'] == 'queued'


def test_batch_ingestion_performance(client):
    """Test batch ingestion handles multiple events efficiently."""
    events = [
        {
            "event_type": "click",
            "timestamp": int(time.time()),
            "user_id": f"user{i}"
        }
        for i in range(100)
    ]
    
    start = time.time()
    response = client.post('/api/v1/events/batch',
                          data=json.dumps({"events": events}),
                          content_type='application/json')
    duration = time.time() - start
    
    assert response.status_code == 200
    assert duration < 0.5, "Batch ingestion should be fast (<500ms for 100 events)"
    data = json.loads(response.data)
    assert data['queued'] == 100


def test_queue_backpressure(client):
    """Test system handles queue full gracefully."""
    events = [{"event_type": "test", "timestamp": int(time.time()), "user_id": f"u{i}"} 
              for i in range(1500)]
    
    response = client.post('/api/v1/events/batch',
                          data=json.dumps({"events": events}),
                          content_type='application/json')
    
    data = json.loads(response.data)
    assert data['failed'] > 0, "Should reject events when queue is full"


def test_buffer_limit_enforcement():
    """Test buffer doesn't grow beyond BUFFER_LIMIT."""
    initial_buffer_size = len(events_buffer)
    assert initial_buffer_size <= BUFFER_LIMIT, f"Buffer should never exceed {BUFFER_LIMIT}"


def test_summary_endpoint(client):
    """Test analytics summary returns metrics."""
    response = client.get('/api/v1/analytics/summary')
    assert response.status_code == 200
    data = json.loads(response.data)
    assert 'processed_count' in data
    assert 'queue_depth' in data
    assert 'flush_count' in data
