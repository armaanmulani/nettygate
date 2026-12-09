#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="benchmarks/results/phase-7"
mkdir -p "$OUT_DIR"

echo "=== E3 Chaos Resilience Benchmark ==="

echo "[1/4] Injecting 30% error rate + 40ms latency into backend-1 (:9001)..."
curl -s -X POST http://localhost:9001/chaos \
  -H "Content-Type: application/json" \
  -d '{"errorRate": 0.30, "latencyMs": 40}' > /dev/null

echo "[2/4] Running load test under active fault injection (500 req/s, 20s)..."
oha -q 500 -c 32 -z 20s http://localhost:8000/ping | tee "$OUT_DIR/e3-chaos-resilience.txt"

echo "[3/4] Scraping resilience metrics..."
curl -s http://localhost:8081/metrics | grep -E "gateway_(retries|timeouts|circuit_breaker_rejections)_total" | tee "$OUT_DIR/e3-metrics.txt"

echo "[4/4] Resetting backend-1 chaos..."
curl -s -X POST http://localhost:9001/chaos \
  -H "Content-Type: application/json" \
  -d '{"errorRate": 0.0, "latencyMs": 0}' > /dev/null
