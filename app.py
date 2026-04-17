"""Analytics Pipeline - Walmart Platform
Real-time analytics data processing.

KNOWN ISSUES:
- Memory leak (accumulating events without limit)
- Blocking processing with high latency
- Under-resourced (intentionally for scorecard demo)
"""
from flask import Flask, request, jsonify
import os, time, random, logging, threading
from functools import wraps

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("analytics-pipeline")

events_buffer = []
processed_count = 0
error_count = 0
pipeline_start = time.time()

ADMIN_API_KEY = os.environ.get("ADMIN_API_KEY")


def require_admin(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not ADMIN_API_KEY:
            logger.error("ADMIN_API_KEY not configured — admin access denied")
            return jsonify({"error": "admin access is disabled"}), 403
        provided = request.headers.get("X-Admin-Key", "")
        if not provided or provided != ADMIN_API_KEY:
            logger.warning("Unauthorized admin access attempt from %s", request.remote_addr)
            return jsonify({"error": "unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated


@app.route("/health")
def health():
    mem_usage_mb = len(events_buffer) * 0.001
    return jsonify({
        "status": "UP",
        "service": "analytics-pipeline",
        "version": "1.4.3",
        "buffer_size": len(events_buffer),
        "memory_estimate_mb": round(mem_usage_mb, 2),
    })


@app.route("/ready")
def ready():
    return jsonify({"status": "READY"})


@app.route("/api/v1/events", methods=["GET"])
def query_events():
    event_type_filter = request.args.get("event_type")
    user_id_filter = request.args.get("user_id")
    
    try:
        limit = int(request.args.get("limit", 100))
        offset = int(request.args.get("offset", 0))
    except ValueError:
        return jsonify({"error": "limit and offset must be integers"}), 400
    
    if limit < 1 or limit > 1000:
        return jsonify({"error": "limit must be between 1 and 1000"}), 400
    if offset < 0:
        return jsonify({"error": "offset must be non-negative"}), 400
    
    filtered_events = events_buffer
    
    if event_type_filter:
        filtered_events = [e for e in filtered_events if e.get("event_type") == event_type_filter]
    
    if user_id_filter:
        filtered_events = [e for e in filtered_events if e.get("user_id") == user_id_filter]
    
    total = len(filtered_events)
    paginated = filtered_events[offset:offset + limit]
    
    return jsonify({
        "events": paginated,
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": offset + limit < total,
    })


@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
    global processed_count, error_count

    data = request.get_json(silent=True)
    if not data or not isinstance(data, dict):
        return jsonify({"error": "invalid JSON body"}), 400

    event_type = data.get("event_type")
    timestamp = data.get("timestamp")
    user_id = data.get("user_id")

    if not all([event_type, timestamp, user_id]):
        return jsonify({"error": "missing required fields: event_type, timestamp, user_id"}), 400

    processing_time = random.uniform(0.5, 3.0)
    time.sleep(processing_time)

    event = {
        "event_id": f"EVT-{processed_count + 1:08d}",
        "event_type": event_type,
        "user_id": user_id,
        "timestamp": timestamp,
        "processed_at": time.time(),
        "processing_time_ms": int(processing_time * 1000),
    }

    events_buffer.append(event)
    processed_count += 1

    return jsonify(event), 201


@app.route("/api/v1/events/batch", methods=["POST"])
def ingest_batch():
    global processed_count, error_count

    data = request.get_json(silent=True)
    if not data or not isinstance(data, dict):
        return jsonify({"error": "invalid JSON body"}), 400

    events = data.get("events", [])
    if not isinstance(events, list):
        return jsonify({"error": "'events' must be a list"}), 400

    results = []
    for evt in events:
        try:
            time.sleep(random.uniform(0.1, 0.5))
            processed_count += 1
            events_buffer.append(evt)
            results.append({"status": "ok", "event_type": evt.get("event_type")})
        except Exception as e:
            error_count += 1
            results.append({"status": "error", "error": str(e)})

    return jsonify({
        "processed": len([r for r in results if r["status"] == "ok"]),
        "errors": len([r for r in results if r["status"] == "error"]),
        "results": results,
    })


@app.route("/api/v1/analytics/summary")
def summary():
    event_types = {}
    for evt in events_buffer:
        et = evt.get("event_type", "unknown")
        event_types[et] = event_types.get(et, 0) + 1

    return jsonify({
        "total_events": len(events_buffer),
        "processed_count": processed_count,
        "error_count": error_count,
        "uptime_seconds": int(time.time() - pipeline_start),
        "event_types": event_types,
        "buffer_size": len(events_buffer),
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
