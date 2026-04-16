"""Analytics Pipeline - Walmart Platform
Real-time analytics data processing.
"""
from flask import Flask, request, jsonify
import os, time, random, logging, threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("analytics-pipeline")

MAX_BUFFER_SIZE = 10_000

events_buffer = deque(maxlen=MAX_BUFFER_SIZE)
event_type_counts = {}
processed_count = 0
error_count = 0
pipeline_start = time.time()
_buffer_lock = threading.Lock()
_executor = ThreadPoolExecutor(max_workers=8)


@app.route("/health")
def health():
    mem_usage_mb = len(events_buffer) * 0.001
    return jsonify({
        "status": "UP",
        "service": "analytics-pipeline",
        "version": "1.5.0",
        "buffer_size": len(events_buffer),
        "buffer_capacity": MAX_BUFFER_SIZE,
        "memory_estimate_mb": round(mem_usage_mb, 2),
    })


@app.route("/ready")
def ready():
    return jsonify({"status": "READY"})


@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
    global processed_count, error_count

    data = request.get_json(silent=True)
    if not data:
        return jsonify({"error": "invalid or missing JSON body"}), 400

    event_type = data.get("event_type")
    timestamp = data.get("timestamp")
    user_id = data.get("user_id")

    if not event_type or not timestamp or not user_id:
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

    with _buffer_lock:
        # If buffer is at capacity, decrement the count for the evicted event
        if len(events_buffer) == MAX_BUFFER_SIZE:
            evicted = events_buffer[0]
            evicted_type = evicted.get("event_type", "unknown")
            event_type_counts[evicted_type] = event_type_counts.get(evicted_type, 1) - 1
            if event_type_counts[evicted_type] <= 0:
                del event_type_counts[evicted_type]

        events_buffer.append(event)
        event_type_counts[event_type] = event_type_counts.get(event_type, 0) + 1
        processed_count += 1

    return jsonify(event), 201


def _process_single_event(evt):
    """Process a single event from a batch. Runs in thread pool."""
    global processed_count, error_count
    try:
        time.sleep(random.uniform(0.1, 0.5))
        event_type = evt.get("event_type", "unknown")
        with _buffer_lock:
            if len(events_buffer) == MAX_BUFFER_SIZE:
                evicted = events_buffer[0]
                evicted_type = evicted.get("event_type", "unknown")
                event_type_counts[evicted_type] = event_type_counts.get(evicted_type, 1) - 1
                if event_type_counts[evicted_type] <= 0:
                    del event_type_counts[evicted_type]

            events_buffer.append(evt)
            event_type_counts[event_type] = event_type_counts.get(event_type, 0) + 1
            processed_count += 1
        return {"status": "ok", "event_type": event_type}
    except Exception as e:
        with _buffer_lock:
            error_count += 1
        return {"status": "error", "error": str(e)}


@app.route("/api/v1/events/batch", methods=["POST"])
def ingest_batch():
    data = request.get_json(silent=True)
    if not data:
        return jsonify({"error": "invalid or missing JSON body"}), 400

    events = data.get("events", [])

    futures = [_executor.submit(_process_single_event, evt) for evt in events]
    results = [f.result() for f in futures]

    return jsonify({
        "processed": sum(1 for r in results if r["status"] == "ok"),
        "errors": sum(1 for r in results if r["status"] == "error"),
        "results": results,
    })


@app.route("/api/v1/analytics/summary")
def summary():
    with _buffer_lock:
        counts_snapshot = dict(event_type_counts)

    return jsonify({
        "total_events": len(events_buffer),
        "processed_count": processed_count,
        "error_count": error_count,
        "uptime_seconds": int(time.time() - pipeline_start),
        "event_types": counts_snapshot,
        "buffer_size": len(events_buffer),
        "buffer_capacity": MAX_BUFFER_SIZE,
    })


@app.route("/api/v1/admin/flush", methods=["POST"])
def flush_buffer():
    global processed_count, error_count
    with _buffer_lock:
        old_count = len(events_buffer)
        events_buffer.clear()
        event_type_counts.clear()
        processed_count = 0
        error_count = 0
    return jsonify({"flushed_events": old_count, "status": "buffer_cleared"})


@app.route("/api/v1/admin/config")
def config():
    return jsonify({
        "kafka_brokers": os.environ.get("KAFKA_BROKERS", "kafka-1.walmart.internal:9092,kafka-2.walmart.internal:9092"),
        "buffer_max_size": MAX_BUFFER_SIZE,
        "schema_registry": os.environ.get("SCHEMA_REGISTRY", "http://schema-registry.walmart.internal:8081"),
        "pipeline_version": "1.5.0",
    })


@app.route("/metrics")
def metrics():
    return (
        f"# HELP analytics_events_processed_total Total events processed\n"
        f"# TYPE analytics_events_processed_total counter\n"
        f"analytics_events_processed_total {processed_count}\n"
        f"# HELP analytics_events_errors_total Total processing errors\n"
        f"# TYPE analytics_events_errors_total counter\n"
        f"analytics_events_errors_total {error_count}\n"
        f"# HELP analytics_buffer_size Current buffer size\n"
        f"# TYPE analytics_buffer_size gauge\n"
        f"analytics_buffer_size {len(events_buffer)}\n"
        f"# HELP analytics_buffer_capacity Max buffer capacity\n"
        f"# TYPE analytics_buffer_capacity gauge\n"
        f"analytics_buffer_capacity {MAX_BUFFER_SIZE}\n"
    ), 200, {"Content-Type": "text/plain"}


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, threaded=True)
