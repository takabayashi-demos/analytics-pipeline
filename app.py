"""Analytics Pipeline - Walmart Platform
Real-time analytics data processing.

PERFORMANCE IMPROVEMENTS:
- Async event processing via background queue
- Buffer size limits to prevent memory leaks
- Summary caching with 60s TTL
"""
from flask import Flask, request, jsonify
import os, time, random, logging, threading
from functools import wraps
from queue import Queue
from collections import deque
import json

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("analytics-pipeline")

events_buffer = deque(maxlen=10000)
event_queue = Queue(maxsize=5000)
processed_count = 0
error_count = 0
pipeline_start = time.time()
summary_cache = {"data": None, "expires_at": 0}
summary_cache_lock = threading.Lock()

ADMIN_API_KEY = os.environ.get("ADMIN_API_KEY")
MAX_BUFFER_SIZE = 10000
CACHE_TTL = 60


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


def process_events_worker():
    """Background worker that processes events from queue."""
    global processed_count, error_count
    
    while True:
        try:
            event_data = event_queue.get()
            if event_data is None:
                break
            
            processing_time = random.uniform(0.5, 3.0)
            time.sleep(processing_time)
            
            event = {
                "event_id": f"EVT-{processed_count + 1:08d}",
                "event_type": event_data["event_type"],
                "user_id": event_data["user_id"],
                "timestamp": event_data["timestamp"],
                "processed_at": time.time(),
                "processing_time_ms": int(processing_time * 1000),
            }
            
            events_buffer.append(event)
            processed_count += 1
            
            if len(events_buffer) >= MAX_BUFFER_SIZE:
                logger.warning("Buffer at capacity (%d events), oldest events being dropped", MAX_BUFFER_SIZE)
            
        except Exception as e:
            logger.error("Error processing event: %s", e)
            error_count += 1
        finally:
            event_queue.task_done()


processing_thread = threading.Thread(target=process_events_worker, daemon=True)
processing_thread.start()


@app.route("/health")
def health():
    mem_usage_mb = len(events_buffer) * 0.001
    return jsonify({
        "status": "UP",
        "service": "analytics-pipeline",
        "version": "1.5.0",
        "buffer_size": len(events_buffer),
        "queue_size": event_queue.qsize(),
        "memory_estimate_mb": round(mem_usage_mb, 2),
    })


@app.route("/ready")
def ready():
    return jsonify({"status": "READY"})


@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
    data = request.get_json(silent=True)
    if not data or not isinstance(data, dict):
        return jsonify({"error": "invalid JSON body"}), 400

    event_type = data.get("event_type")
    timestamp = data.get("timestamp")
    user_id = data.get("user_id")

    if not all([event_type, timestamp, user_id]):
        return jsonify({"error": "missing required fields: event_type, timestamp, user_id"}), 400

    try:
        event_queue.put_nowait({
            "event_type": event_type,
            "user_id": user_id,
            "timestamp": timestamp,
        })
    except:
        return jsonify({"error": "queue full, try again later"}), 503

    return jsonify({
        "status": "accepted",
        "event_type": event_type,
        "queue_position": event_queue.qsize(),
    }), 202


@app.route("/api/v1/events/batch", methods=["POST"])
def ingest_batch():
    data = request.get_json(silent=True)
    if not data or not isinstance(data, dict):
        return jsonify({"error": "invalid JSON body"}), 400

    events = data.get("events", [])
    if not isinstance(events, list):
        return jsonify({"error": "'events' must be a list"}), 400

    accepted = 0
    rejected = 0
    
    for evt in events:
        try:
            event_queue.put_nowait(evt)
            accepted += 1
        except:
            rejected += 1

    return jsonify({
        "accepted": accepted,
        "rejected": rejected,
        "queue_size": event_queue.qsize(),
    }), 202


@app.route("/api/v1/analytics/summary")
def summary():
    global summary_cache
    
    with summary_cache_lock:
        now = time.time()
        if summary_cache["data"] and summary_cache["expires_at"] > now:
            return jsonify(summary_cache["data"])
    
    event_types = {}
    buffer_list = list(events_buffer)
    for evt in buffer_list:
        et = evt.get("event_type", "unknown")
        event_types[et] = event_types.get(et, 0) + 1

    result = {
        "total_events": len(buffer_list),
        "processed_count": processed_count,
        "error_count": error_count,
        "uptime_seconds": int(time.time() - pipeline_start),
        "event_types": event_types,
        "buffer_size": len(buffer_list),
        "queue_size": event_queue.qsize(),
    }
    
    with summary_cache_lock:
        summary_cache["data"] = result
        summary_cache["expires_at"] = time.time() + CACHE_TTL
    
    return jsonify(result)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False)