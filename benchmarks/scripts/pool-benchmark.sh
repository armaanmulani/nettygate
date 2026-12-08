#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="benchmarks/results/phase-5"
mkdir -p "$OUT_DIR"

echo "=== E2 Upstream Connection Pool Benchmark ==="

echo "[1/3] Warming up JVM & connection pool for 10s..."
oha -q 500 -c 32 -z 10s http://localhost:8000/ping > /dev/null

echo "[2/3] Running pooled gateway benchmark (1000 req/s, 30s)..."
oha -q 1000 -c 32 -z 30s http://localhost:8000/ping | tee "$OUT_DIR/e2-pooled-gateway.txt"

echo "[3/3] Checking TIME_WAIT sockets & pool hit metrics..."
ss -tan | awk '/TIME-WAIT/ {count++} END {print "TIME_WAIT sockets:", count+0}' | tee "$OUT_DIR/e2-sockets.txt"
curl -s http://localhost:8081/metrics | grep -E "gateway_pool_(hits|misses|rejected)_total" | tee "$OUT_DIR/e2-pool-metrics.txt"