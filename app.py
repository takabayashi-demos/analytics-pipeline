"""Analytics Pipeline - Walmart Platform
Real-time analytics data processing.
"""
from collections import deque
from flask import Flask, request, jsonify
import os, time, random, logging, threading

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("analytics-pipeline")

MAX_BUFFER_SIZE = 10000

events_buffer = deque(maxlen=MAX_BUFFER_SIZE)
processed_count = 0
error_count = 0
pipeline_start = time.time()
_buffer_lock = threading.Lock()


@app.route("/health")
def health():
    with _buffer_lock:
        buf_len = len(events_buffer)
    mem_usage_mb = buf_len * 0.001  # rough estimate
    capacity_pct = round(buf_len / MAX_BUFFER_SIZE * 100, 1)
    status = "DEGRADED" if capacity_pct >= 90 else "UP"
    return jsonify({
        "status": status,
        "service": "analytics-pipeline",
        "version": "1.4.3",
        "buffer_size": buf_len,
        "buffer_capacity_pct": capacity_pct,
        "memory_estimate_mb": round(mem_usage_mb, 2),
    })


@app.route("/ready")
def ready():
    return jsonify({"status": "READY"})


@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
    global processed_count, error_count

    data = request.get_json()

    event_type = data["event_type"]
    timestamp = data["timestamp"]
    user_id = data["user_id"]

    processing_time = random.uniform(0.5, 3.0)
    time.sleep(processing_time)

    with _buffer_lock:
        processed_count += 1
        event = {
            "event_id": f"EVT-{processed_count:08d}",
            "event_type": event_type,
            "user_id": user_id,
            "timestamp": timestamp,
            "processed_at": time.time(),
            "processing_time_ms": int(processing_time * 1000),
        }
        events_buffer.append(event)

    return jsonify(event), 201


@app.route("/api/v1/events/batch", methods=["POST"])
def ingest_batch():
    global processed_count, error_count

    data = request.get_json()
    events = data.get("events", [])

    results = []
    for evt in events:
        try:
            time.sleep(random.uniform(0.1, 0.5))
            with _buffer_lock:
                processed_count += 1
                events_buffer.append(evt)
            results.append({"status": "ok", "event_type": evt.get("event_type")})
        except Exception as e:
            with _buffer_lock:
                error_count += 1
            results.append({"status": "error", "error": str(e)})

    return jsonify({
        "processed": len([r for r in results if r["status"] == "ok"]),
        "errors": len([r for r in results if r["status"] == "error"]),
        "results": results,
    })


@app.route("/api/v1/analytics/summary")
def summary():
    with _buffer_lock:
        buffer_snapshot = list(events_buffer)
        current_processed = processed_count
        current_errors = error_count

    event_types = {}
    for evt in buffer_snapshot:
        et = evt.get("event_type", "unknown")
        event_types[et] = event_types.get(et, 0) + 1

    return jsonify({
        "total_events": len(buffer_snapshot),
        "processed_count": current_processed,
        "error_count": current_errors,
        "uptime_seconds": int(time.time() - pipeline_start),
        "event_types": event_types,
        "buffer_size": len(buffer_snapshot),
    })


@app.route("/api/v1/admin/flush", methods=["POST"])
def flush_buffer():
    global processed_count, error_count
    with _buffer_lock:
        old_count = len(events_buffer)
        events_buffer.clear()
        processed_count = 0
        error_count = 0
    return jsonify({"flushed_events": old_count, "status": "buffer_cleared"})


@app.route("/api/v1/admin/config")
def config():
    return jsonify({
        "kafka_brokers": "kafka-1.walmart.internal:9092,kafka-2.walmart.internal:9092",
        "buffer_max_size": MAX_BUFFER_SIZE,
        "pipeline_version": "1.4.3",
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
