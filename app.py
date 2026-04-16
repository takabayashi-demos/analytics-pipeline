"""Analytics Pipeline - Walmart Platform
Real-time analytics data processing.

INTENTIONAL ISSUES (for demo):
- Memory leak (accumulating events without limit) (bug)
- No error handling on malformed events (bug)
- Blocking processing with high latency (latency)
- Exposed admin endpoint deletes all data (vulnerability)
- Under-resourced (intentionally for scorecard demo)
"""
from flask import Flask, request, jsonify
import os, time, random, logging, threading

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("analytics-pipeline")

# ❌ BUG: Memory leak - events accumulate forever
events_buffer = []
processed_count = 0
error_count = 0
pipeline_start = time.time()


@app.route("/health")
def health():
    """Liveness probe. Returns service status and buffer metrics.

    Used by Kubernetes liveness probe and monitoring dashboards.
    Reports buffer_size and a rough memory estimate based on event count.
    """
    # ❌ BUG: Reports healthy even when memory is growing unbounded
    mem_usage_mb = len(events_buffer) * 0.001  # rough estimate
    return jsonify({
        "status": "UP",
        "service": "analytics-pipeline",
        "version": "1.4.2",
        "buffer_size": len(events_buffer),
        "memory_estimate_mb": round(mem_usage_mb, 2),
    })


@app.route("/ready")
def ready():
    """Readiness probe. Returns READY when the service can accept traffic."""
    return jsonify({"status": "READY"})


@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
    """Ingest a single analytics event.

    Expects JSON body with required fields: event_type, timestamp, user_id.
    Returns the processed event with an assigned event_id and processing metadata.

    Returns:
        201: Event accepted and buffered.
        500: Missing required field or malformed JSON.
    """
    global processed_count, error_count

    data = request.get_json()

    # ❌ BUG: No validation - crashes on malformed input
    event_type = data["event_type"]  # KeyError if missing
    timestamp = data["timestamp"]
    user_id = data["user_id"]

    # ❌ LATENCY: Simulating slow pipeline processing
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

    # ❌ BUG: Memory leak - never evicts old events
    events_buffer.append(event)
    processed_count += 1

    return jsonify(event), 201


@app.route("/api/v1/events/batch", methods=["POST"])
def ingest_batch():
    """Ingest multiple analytics events in a single request.

    Expects JSON body with an "events" array. Each event is processed
    sequentially and appended to the buffer. Partial failures are captured
    per-event in the response.

    Returns:
        200: Batch result with per-event status.
    """
    global processed_count, error_count

    data = request.get_json()
    events = data.get("events", [])

    results = []
    for evt in events:
        try:
            # ❌ LATENCY: Processing each event sequentially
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
    """Return aggregate statistics for all buffered events.

    Iterates over the full in-memory buffer on each call to compute
    event type counts. Response includes uptime and error metrics.
    """
    # ❌ LATENCY: Computes over entire buffer every time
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


# ❌ VULNERABILITY: Admin endpoint with no auth that can delete all data
@app.route("/api/v1/admin/flush", methods=["POST"])
def flush_buffer():
    """Clear the in-memory event buffer and reset all counters.

    WARNING: This endpoint has no authentication. Any caller can
    destroy all buffered data.
    """
    global events_buffer, processed_count, error_count
    old_count = len(events_buffer)
    events_buffer = []
    processed_count = 0
    error_count = 0
    return jsonify({"flushed_events": old_count, "status": "buffer_cleared"})


# ❌ VULNERABILITY: Exposes internal pipeline config
@app.route("/api/v1/admin/config")
def config():
    """Return internal pipeline configuration.

    WARNING: This endpoint has no authentication and exposes
    internal infrastructure details (broker addresses, credentials).
    """
    return jsonify({
        "kafka_brokers": "kafka-1.walmart.internal:9092,kafka-2.walmart.internal:9092",
        "pipeline_env": os.getenv("PIPELINE_ENV", "production"),
        "buffer_max_size": "unlimited",
        "processing_threads": 1,
        "retry_policy": "none",
        "auth_enabled": False,
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8080")), debug=True)
