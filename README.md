# analytics-pipeline

Real-time event ingestion and analytics aggregation service for the Walmart platform.

**Team:** Data Platform 
**Runtime:** Python 3.11 / Flask 
**Port:** 8080 (default)

## Quickstart

```bash
# Install dependencies
pip install -r requirements.txt

# Run locally
export FLASK_APP=app.py
export PIPELINE_ENV=development
flask run --host=0.0.0.0 --port=8080
```

With Docker:

```bash
docker build -t analytics-pipeline:latest .
docker run -p 8080:8080 analytics-pipeline:latest
```

## API Reference

### Health & Readiness

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Returns service health status, buffer size, and estimated memory usage |
| `/ready` | GET | Kubernetes readiness probe |

```bash
curl http://localhost:8080/health
```

```json
{
  "status": "UP",
  "service": "analytics-pipeline",
  "version": "1.4.2",
  "buffer_size": 0,
  "memory_estimate_mb": 0.0
}
```

### Event Ingestion

#### POST `/api/v1/events`

Ingest a single analytics event.

**Request body:**

```json
{
  "event_type": "page_view",
  "timestamp": "2026-04-15T10:30:00Z",
  "user_id": "USR-12345"
}
```

**Response (201):**

```json
{
  "event_id": "EVT-00000001",
  "event_type": "page_view",
  "user_id": "USR-12345",
  "timestamp": "2026-04-15T10:30:00Z",
  "processed_at": 1744700000.0,
  "processing_time_ms": 1200
}
```

All three fields (`event_type`, `timestamp`, `user_id`) are required. Requests missing any field will return a 500 error.

#### POST `/api/v1/events/batch`

Ingest multiple events in a single request.

**Request body:**

```json
{
  "events": [
    {"event_type": "page_view", "timestamp": "2026-04-15T10:30:00Z", "user_id": "USR-001"},
    {"event_type": "add_to_cart", "timestamp": "2026-04-15T10:30:05Z", "user_id": "USR-002"}
  ]
}
```

**Response (200):**

```json
{
  "processed": 2,
  "errors": 0,
  "results": [
    {"status": "ok", "event_type": "page_view"},
    {"status": "ok", "event_type": "add_to_cart"}
  ]
}
```

### Analytics

#### GET `/api/v1/analytics/summary`

Returns aggregate statistics across all buffered events.

```bash
curl http://localhost:8080/api/v1/analytics/summary
```

```json
{
  "total_events": 150,
  "processed_count": 150,
  "error_count": 3,
  "uptime_seconds": 3600,
  "event_types": {"page_view": 80, "add_to_cart": 45, "purchase": 25},
  "buffer_size": 150
}
```

### Admin

#### POST `/api/v1/admin/flush`

Clears the in-memory event buffer and resets all counters. **No authentication required in current version.**

#### GET `/api/v1/admin/config`

Returns internal pipeline configuration. **No authentication required in current version.**

> **Warning:** Both admin endpoints are unauthenticated. Do not expose this service to untrusted networks without adding an auth layer.

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PIPELINE_ENV` | `production` | Runtime environment (`development`, `staging`, `production`) |
| `FLASK_APP` | `app.py` | Flask entrypoint |
| `PORT` | `8080` | Listen port |

## Architecture

```
                     +-------------------+
  HTTP POST /events  |                   |
 ───────────────────>│ analytics-pipeline│
                     |   (Flask/Python)  |
                     |                   |
                     |  [events_buffer]  │── in-memory list, no eviction
                     |                   |
                     +-------------------+
                              |
                     GET /analytics/summary
```

The service stores all ingested events in an in-memory list (`events_buffer`). There is no persistence layer, message queue, or TTL-based eviction in the current version. Restarting the process loses all buffered data.

## Known Limitations

- **No event eviction:** The buffer grows without bound, which will eventually cause OOM under sustained load.
- **No input validation:** Missing required fields on `/api/v1/events` causes an unhandled `KeyError`.
- **Synchronous processing:** Each event incurs a blocking delay (0.5-3s), limiting throughput.
- **Unauthenticated admin routes:** `/admin/flush` and `/admin/config` are open to any caller.
- **No persistence:** All data lives in process memory and is lost on restart.

## Contributing

See the team wiki for contribution guidelines. Run the test suite before opening a PR:

```bash
pytest test_app.py -v
```
