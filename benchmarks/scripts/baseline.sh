#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="benchmarks/results/phase-3"
mkdir -p "$OUT_DIR"

RATE=${RATE:-1000}
DURATION=${DURATION:-30s}
CONNECTIONS=${CONNECTIONS:-32}

echo "=== E1 Baseline Benchmark (Rate=${RATE} req/s, Duration=${DURATION}) ==="

echo "[1/3] Warming up JVM & backend for 10s..."
oha -c 16 -z 10s -q 500 --no-tui http://localhost:8000/ping > /dev/null

echo "[2/3] Running Direct-to-Backend baseline (port 9001)..."
oha -c "$CONNECTIONS" -z "$DURATION" -q "$RATE" --no-tui \
  http://localhost:9001/ping | tee "$OUT_DIR/e1-direct.txt"

echo "[3/3] Running Through-Gateway baseline (port 8000)..."
oha -c "$CONNECTIONS" -z "$DURATION" -q "$RATE" --no-tui \
  http://localhost:8000/ping | tee "$OUT_DIR/e1-gateway.txt"
