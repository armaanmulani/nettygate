#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="benchmarks/results/phase-8"
mkdir -p "$OUT_DIR"

echo "=== E4 Distributed Rate Limiting Benchmark ==="
echo "[1/2] Sending 200 req/s against /limited (50 req/s Redis sliding window limit)..."
oha -q 200 -c 16 -z 10s http://localhost:8000/limited/ping | tee "$OUT_DIR/e4-ratelimit.txt"

echo "[2/2] Scraping rate limit metrics..."
curl -s http://localhost:8081/metrics | grep "gateway_ratelimit_requests_total" | tee "$OUT_DIR/e4-metrics.txt"
