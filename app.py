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

# Processing configuration
MIN_PROCESSING_TIME_SEC = 0.5
MAX_PROCESSING_TIME_SEC = 3.0
BATCH_MIN_PROCESSING_TIME_SEC = 0.1
BATCH_MAX_PROCESSING_TIME_SEC = 0.5
MEMORY_ESTIMATE_FACTOR = 0.001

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


def validate_event_data(data):
    """Validate event data structure and required fields.
    
    Returns:
        tuple: (is_valid: bool, error_response: dict|None)
    """
    if not data or not isinstance(data, dict):
        return False, ({"error": "invalid JSON body"}, 400)
    
    event_type = data.get("event_type")
    timestamp = data.get("timestamp")
    user_id = data.get("user_id")
    
    if not all([event_type, timestamp, user_id]):
        return False, ({"error": "missing required fields: event_type, timestamp, user_id"}, 400)
    
    return True, None


@app.route("/health")
def health():
    mem_usage_mb = len(events_buffer) * MEMORY_ESTIMATE_FACTOR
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


@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
    global processed_count, error_count

    data = request.get_json(silent=True)
    is_valid, error_response = validate_event_data(data)
    if not is_valid:
        return jsonify(error_response[0]), error_response[1]

    event_type = data.get("event_type")
    timestamp = data.get("timestamp")
    user_id = data.get("user_id")

    processing_time = random.uniform(MIN_PROCESSING_TIME_SEC, MAX_PROCESSING_TIME_SEC)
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
            time.sleep(random.uniform(BATCH_MIN_PROCESSING_TIME_SEC, BATCH_MAX_PROCESSING_TIME_SEC))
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
    app.run(host="0.0.0.0", port=8080)
