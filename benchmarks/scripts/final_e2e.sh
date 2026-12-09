#!/usr/bin/env bash
set -euo pipefail

mkdir -p benchmarks/results/phase-11

echo "=== NettyGate Phase 11 Final E2E Benchmark ==="
echo "[1/3] Baseline throughput & latency (1000 RPS, 20s) via oha..."
oha -z 20s -q 1000 -c 64 http://localhost:8000/api/ping > benchmarks/results/phase-11/e2e-baseline.txt
cat benchmarks/results/phase-11/e2e-baseline.txt

echo "[2/3] Live Control-Plane hot reload during active traffic..."
oha -z 10s -q 500 -c 32 http://localhost:8000/dynamic/ping > benchmarks/results/phase-11/e2e-hotswap.txt &
LOAD_PID=$!
sleep 3

curl -s -X PUT http://localhost:8090/api/v1/routes/dynamic-ping \
  -H "Content-Type: application/json" \
  -d '{"id":"dynamic-ping","host":"","pathPrefix":"/dynamic","upstreamGroupName":"dynamic-backends","stripPrefix":true,"timeoutMs":1500}' > /dev/null

wait $LOAD_PID
cat benchmarks/results/phase-11/e2e-hotswap.txt

echo "[3/3] Scraping Prometheus metrics snapshot..."
curl -s http://localhost:8081/metrics | grep -E '^gateway_(active|inflight|pool_|circuit_|rate_limit_|request_duration_seconds_count)' > benchmarks/results/phase-11/prometheus-sample.txt
cat benchmarks/results/phase-11/prometheus-sample.txt
