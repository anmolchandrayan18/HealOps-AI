import os
import time
import random
from flask import Flask, jsonify, request

app = Flask(__name__)
SERVICE_NAME = os.getenv("SERVICE_NAME", "service")
PORT = int(os.getenv("SERVICE_PORT", "5001"))
MODE = "normal"
STARTED_AT = time.time()

@app.get("/health")
def health():
    return jsonify({
        "service": SERVICE_NAME,
        "status": "healthy",
        "uptime_seconds": round(time.time() - STARTED_AT, 2),
        "mode": MODE
    })

@app.post("/mode")
def set_mode():
    global MODE
    payload = request.get_json(silent=True) or {}
    requested = payload.get("mode", "normal")
    if requested not in ("normal", "slow"):
        return jsonify({"error": "mode must be normal or slow"}), 400
    MODE = requested
    return jsonify({"service": SERVICE_NAME, "mode": MODE})

@app.get("/work")
def work():
    # Simulate a normal request or a latency incident.
    delay = random.uniform(0.05, 0.14) if MODE == "normal" else random.uniform(1.4, 1.8)
    started = time.perf_counter()
    time.sleep(delay)
    latency_ms = (time.perf_counter() - started) * 1000
    simulated_cpu = random.uniform(20, 65) if MODE == "normal" else random.uniform(75, 98)
    simulated_error_rate = random.uniform(0.0, 0.02) if MODE == "normal" else random.uniform(0.08, 0.20)
    return jsonify({
        "service": SERVICE_NAME,
        "latency_ms": round(latency_ms, 2),
        "error_rate": round(simulated_error_rate, 3),
        "cpu_percent": round(simulated_cpu, 1),
        "mode": MODE
    })

if __name__ == "__main__":
    app.run(host="127.0.0.1", port=PORT, threaded=True, use_reloader=False)
