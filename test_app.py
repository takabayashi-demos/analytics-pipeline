import pytest
import json
from app import app, events_buffer, processed_count


@pytest.fixture
def client():
    app.config['TESTING'] = True
    with app.test_client() as client:
        yield client


@pytest.fixture(autouse=True)
def reset_buffer():
    events_buffer.clear()
    yield
    events_buffer.clear()


def test_query_events_empty(client):
    response = client.get('/api/v1/events')
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data['events'] == []
    assert data['total'] == 0
    assert data['has_more'] is False


def test_query_events_with_data(client):
    events_buffer.extend([
        {"event_id": "EVT-001", "event_type": "click", "user_id": "user1"},
        {"event_id": "EVT-002", "event_type": "view", "user_id": "user2"},
        {"event_id": "EVT-003", "event_type": "click", "user_id": "user3"},
    ])

    response = client.get('/api/v1/events')
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data['events']) == 3
    assert data['total'] == 3
    assert data['has_more'] is False


def test_query_events_pagination(client):
    events_buffer.extend([{"event_id": f"EVT-{i:03d}", "event_type": "test"} for i in range(150)])

    response = client.get('/api/v1/events?limit=50&offset=0')
    data = json.loads(response.data)
    assert len(data['events']) == 50
    assert data['total'] == 150
    assert data['has_more'] is True

    response = client.get('/api/v1/events?limit=50&offset=100')
    data = json.loads(response.data)
    assert len(data['events']) == 50
    assert data['offset'] == 100
    assert data['has_more'] is False


def test_query_events_filter_by_type(client):
    events_buffer.extend([
        {"event_id": "EVT-001", "event_type": "click"},
        {"event_id": "EVT-002", "event_type": "view"},
        {"event_id": "EVT-003", "event_type": "click"},
        {"event_id": "EVT-004", "event_type": "purchase"},
    ])

    response = client.get('/api/v1/events?event_type=click')
    data = json.loads(response.data)
    assert len(data['events']) == 2
    assert data['total'] == 2
    assert all(e['event_type'] == 'click' for e in data['events'])


def test_query_events_invalid_limit(client):
    response = client.get('/api/v1/events?limit=0')
    assert response.status_code == 400
    data = json.loads(response.data)
    assert 'limit must be between' in data['error']

    response = client.get('/api/v1/events?limit=2000')
    assert response.status_code == 400


def test_query_events_invalid_offset(client):
    response = client.get('/api/v1/events?offset=-1')
    assert response.status_code == 400
    data = json.loads(response.data)
    assert 'offset must be non-negative' in data['error']


def test_query_events_combined_filter_and_pagination(client):
    events_buffer.extend([{"event_id": f"EVT-{i:03d}", "event_type": "click" if i % 2 == 0 else "view"} for i in range(100)])

    response = client.get('/api/v1/events?event_type=click&limit=10&offset=5')
    data = json.loads(response.data)
    assert len(data['events']) == 10
    assert data['total'] == 50
    assert all(e['event_type'] == 'click' for e in data['events'])
