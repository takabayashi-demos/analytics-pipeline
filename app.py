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
    return jsonify({"status": "READY"})

@app.route("/api/v1/events", methods=["POST"])
def ingest_event():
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
    global events_buffer, processed_count, error_count
    old_count = len(events_buffer)
    events_buffer = []
    processed_count = 0
    error_count = 0
    return jsonify({"flushed_events": old_count, "status": "buffer_cleared"})

# ❌ VULNERABILITY: Exposes internal pipeline config
@app.route("/api/v1/admin/config")
def config():
    return jsonify({
        "kafka_brokers": "kafka-1.walmart.internal:9092,kafka-2.walmart.internal:9092",
        "consumer_group": "analytics-pipeline-prod",
        "batch_size": 1000,
        "processing_threads": 4,
        "s3_bucket": "s3://walmart-analytics-prod/raw-events/",
        "aws_access_key": "AKIAIOSFODNN7EXAMPLE",
        "aws_secret_key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    })

@app.route("/metrics")
def metrics():
    return f"""# HELP analytics_events_processed_total Total events processed
# TYPE analytics_events_processed_total counter
analytics_events_processed_total {processed_count}
# HELP analytics_events_buffer_size Current buffer size (memory leak)
# TYPE analytics_events_buffer_size gauge
analytics_events_buffer_size {len(events_buffer)}
# HELP analytics_errors_total Total processing errors
# TYPE analytics_errors_total counter
analytics_errors_total {error_count}
# HELP analytics_service_up Service health
# TYPE analytics_service_up gauge
analytics_service_up 1
"""

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8080")))
# Schema validator
# DLQ handler
# Circular buffer
# Use IAM roles
# Sliding window aggregation
# Async processor
# Funnel analysis
# JSON error handling


# --- security: add rate limiting to processor ---
"""Tests for processor in analytics-pipeline."""
import pytest
import time


class TestProcessor:
    """Test suite for processor operations."""

    def test_health_endpoint(self, client):
        """Health endpoint should return UP."""
        response = client.get("/health")
        assert response.status_code == 200
        data = response.get_json()


# --- refactor: extract pipeline into separate module ---
"""Tests for validator in analytics-pipeline."""
import pytest
import time


class TestValidator:
    """Test suite for validator operations."""

    def test_health_endpoint(self, client):


# --- feat: add funnel analysis endpoint ---
"""Module for real-time dashboard in analytics-pipeline."""
import logging
import time
from functools import lru_cache
from typing import Optional, Dict, List

logger = logging.getLogger("analytics-pipeline.validator")


class ValidatorHandler:
    """Handles validator operations for analytics-pipeline."""

    def __init__(self, config: Optional[Dict] = None):
        self.config = config or {}
        self._cache = {}
        self._metrics = {"requests": 0, "errors": 0, "latency_sum": 0}
        logger.info(f"Initialized validator handler")

    def process(self, data: Dict) -> Dict:
