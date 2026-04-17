"""Analytics Pipeline - Walmart Platform
Real-time analytics data processing.

PERFORMANCE IMPROVEMENTS:
- Async event processing with background worker
- Bounded buffer prevents memory leaks
- Non-blocking API endpoints
"""
from flask import Flask, request, jsonify
import os, time, random, logging, threading, queue
from functools import wraps

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("analytics-pipeline")

event_queue = queue.Queue(maxsize=1000)
events_buffer = []
processed_count = 0
error_count = 0
flush_count = 0
pipeline_start = time.time()
BUFFER_LIMIT = 10000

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


def background_processor():
    """Background worker that processes events from queue."""
    global processed_count, error_count, flush_count
    
    while True:
        try:
            event = event_queue.get(timeout=5)
            if event is None:
                break
            
            processing_time = random.uniform(0.5, 3.0)
            time.sleep(processing_time)
            
            event["processed_at"] = time.time()
            event["processing_time_ms"] = int(processing_time * 1000)
            
            if len(events_buffer) >= BUFFER_LIMIT:
                logger.warning(f"Buffer limit reached ({BUFFER_LIMIT}), flushing oldest 50%")
                events_buffer[:] = events_buffer[BUFFER_LIMIT // 2:]
                flush_count += 1
            
            events_buffer.append(event)
            processed_count += 1
            event_queue.task_done()
            
        except queue.Empty:
            continue
        except Exception as e:
            error_count += 1
            logger.error(f"Error processing event: {e}")
            event_queue.task_done()


worker_thread = threading.Thread(target=background_processor, daemon=True)
worker_thread.start()


@app.route("/health")
def health():
    mem_usage_mb = len(events_buffer) * 0.001
    return jsonify({
        "status": "UP",
        "service": "analytics-pipeline",
        "version": "2.0.0",
        "buffer_size": len(events_buffer),
        "queue_depth": event_queue.qsize(),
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

    event = {
        "event_id": f"EVT-{processed_count + event_queue.qsize() + 1:08d}",
        "event_type": event_type,
        "user_id": user_id,
        "timestamp": timestamp,
    }

    try:
        event_queue.put_nowait(event)
        return jsonify({"event_id": event["event_id"], "status": "queued"}), 202
    except queue.Full:
        return jsonify({"error": "queue full, try again later"}), 503


@app.route("/api/v1/events/batch", methods=["POST"])
def ingest_batch():
    data = request.get_json(silent=True)
    if not data or not isinstance(data, dict):
        return jsonify({"error": "invalid JSON body"}), 400

    events = data.get("events", [])
    if not isinstance(events, list):
        return jsonify({"error": "'events' must be a list"}), 400

    queued = 0
    failed = 0
    
    for evt in events:
        try:
            event_queue.put_nowait(evt)
            queued += 1
        except queue.Full:
            failed += 1

    return jsonify({
        "queued": queued,
        "failed": failed,
        "queue_depth": event_queue.qsize(),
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
        "flush_count": flush_count,
        "queue_depth": event_queue.qsize(),
        "uptime_seconds": int(time.time() - pipeline_start),
        "event_types": event_types,
        "buffer_size": len(events_buffer),
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
