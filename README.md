<!-- Remaining HTML comments in this file:

* Commented-out blocks in section 13 (optional experiments) are ready to paste: run the experiment, fill in the numbers, then remove the comment markers. Delete all of them before publishing if you like; they are invisible on GitHub anyway. -->

<h1 align="center">NettyGate</h1>

<p align="center"> A non-blocking Layer-7 reverse proxy, load balancer and API gateway built from scratch on Netty, with a Spring Boot control plane, Redis-backed distributed rate limiting and Kafka-driven live configuration. </p>

<p align="center"> <img alt="Java 21" src="https://img.shields.io/badge/Java-21-orange"> <img alt="Netty 4.1" src="https://img.shields.io/badge/Netty-4.1-blue"> <img alt="Spring Boot 3.4" src="https://img.shields.io/badge/Spring%20Boot-3.4-brightgreen"> <img alt="Docker" src="https://img.shields.io/badge/Docker-ready-2496ED"> <img alt="License" src="https://img.shields.io/badge/License-MIT-yellow"> </p>

---

## Table of Contents

 1. [Overview](#1-overview)
 2. [Highlights](#2-highlights)
 3. [Architecture](#3-architecture)
 4. [Request lifecycle](#4-request-lifecycle)
 5. [Tech stack](#5-tech-stack)
 6. [Build phases](#6-build-phases)
 7. [Repository structure](#7-repository-structure)
 8. [Getting started](#8-getting-started)
 9. [Configuration](#9-configuration)
10. [Control plane API](#10-control-plane-api)
11. [Feature deep dive](#11-feature-deep-dive)
12. [Observability](#12-observability)
13. [Benchmarks](#13-benchmarks)
14. [Testing](#14-testing)
15. [Design decisions](#15-design-decisions)
16. [Limitations](#16-limitations)
17. [Roadmap](#17-roadmap)
18. [License and author](#18-license-and-author)

---

## 1. Overview

NettyGate sits between clients and a set of backend services. It accepts HTTP/1.1 traffic, decides where each request should go, protects the backends, and reports on everything it does.

It is built on **Netty's event-loop model** rather than on a framework gateway, so that connection handling, pooling, backpressure and failure handling are explicit and measurable. The project is split into two planes:

* **Data plane (`gateway-core`)**: a non-blocking Netty proxy that handles live traffic. Request handling never makes a blocking call or a database query.
* **Control plane (`control-plane`)**: a Spring Boot service that stores configuration in PostgreSQL and publishes changes to Kafka. Gateway nodes apply new configuration at runtime without restarting (see the live-swap test in [B4](#136-b4-live-hot-reload-under-load)).

**What problem does it solve?** It gives a set of backend services a single, observable and protected entry point: routing, load balancing, resilience, rate limiting and authentication in one place, with every behavior backed by metrics. It was built from the ground up to explore low-level Netty event-loop engineering, pooled-buffer memory discipline, and control/data-plane separation in distributed systems.

---

## 2. Highlights

**Proxy core**

* Non-blocking HTTP/1.1 reverse proxy on Netty 4.1.115.Final using the Linux native `epoll` transport
* Zero-thread-hop design: upstream connections run on the same `EventLoop` as the client connection
* Pooled direct memory (`PooledByteBufAllocator`) with strict reference-count discipline
* Header rewriting and `X-Forwarded-*` propagation

**Routing**

* Path-prefix and virtual-host routing with deterministic precedence
* Path normalization and path-traversal prevention
* Lock-free copy-on-write configuration swapped through an `AtomicReference`

**Connection management**

* Per-`EventLoop` partitioned upstream connection pools, keyed by `(EventLoop, UpstreamTarget)`
* HTTP/1.1 keep-alive reuse, bounded pool sizes, pending-acquire queues and idle eviction
* Backpressure through `WriteBufferWaterMark` (`32 KiB` low / `64 KiB` high) and `AUTO_READ` control

**Load balancing**

* Round-robin, weighted round-robin and least-connections strategies
* Health-aware target selection

**Fault tolerance**

* Sliding-window circuit breaker (`CLOSED`, `OPEN`, `HALF_OPEN`)
* Bounded retries for idempotent methods with exponential backoff and jitter
* Global retry budget (`20%` default) to prevent retry storms
* Per-route response timeouts

**Security and traffic control**

* Distributed token-bucket rate limiting on Redis 7 using atomic Lua scripts and the async Lettuce client
* Stateless JWT verification (HMAC-SHA256), API-key authentication and role-based access control
* Inbound header sanitization to block spoofing of `X-Authenticated-*` headers

**Operations**

* Spring Boot 3.4 admin API with PostgreSQL persistence and Kafka event publishing
* Live hot-swap of routing configuration (0 failed requests in the 5,000-request live-swap test, see [B4](#136-b4-live-hot-reload-under-load))
* Prometheus metrics, a dedicated management server and provisioned Grafana dashboards
* Multi-stage, non-root Docker images; Generational ZGC tuning; graceful connection draining on shutdown

---

## 3. Architecture

```mermaid
flowchart LR
    C[Clients] --> G1
    C --> G2

    subgraph DP[Data plane - gateway-core]
        G1[Gateway node 1<br/>Netty + epoll]
        G2[Gateway node N<br/>Netty + epoll]
    end

    G1 --> B1[Backend 1<br/>:9001]
    G1 --> B2[Backend 2<br/>:9002]
    G2 --> B2
    G2 --> B3[Backend 3<br/>:9003]

    G1 -. rate limit checks .-> R[(Redis 7)]
    G2 -. rate limit checks .-> R

    subgraph CP[Control plane]
        A[Spring Boot Admin API<br/>:8090]
        P[(PostgreSQL 16)]
        A --> P
    end

    A -- publishes config events --> K{{Kafka<br/>nettygate.config.events}}
    K -- consumed by ControlPlaneSyncClient --> G1
    K -- consumed by ControlPlaneSyncClient --> G2
    G1 -. fallback snapshot polling .-> A
    G2 -. fallback snapshot polling .-> A

    G1 -- /metrics :8081 --> PR[Prometheus :9090]
    G2 -- /metrics :8081 --> PR
    PR --> GR[Grafana :3000]
```

> The diagram illustrates the horizontal multi-node architecture; the default `deploy/docker-compose.yml` `--profile full-stack` runs a single `gateway-core` instance (`nettygate-data-plane`), and additional gateway nodes can be started with `GATEWAY_CONFIG` pointing to the same Kafka broker and control plane.

### Why two planes

|  | Data plane | Control plane |
| --- | --- | --- |
| Job | Move live traffic | Manage configuration |
| Stack | Netty, async Redis | Spring Boot, JPA, PostgreSQL, Kafka |
| Latency sensitive | Yes | No |
| May block | Never | Yes |
| State | In-memory immutable snapshot | PostgreSQL (source of truth) |

The request path only reads an in-memory snapshot. Database and Kafka work happen off the request path, so a slow database cannot slow down traffic.

---

## 4. Request lifecycle

 1. **Accept:** a worker `EventLoop` owns the client connection for its entire lifetime.
 2. **Decode:** `HttpServerCodec` and `HttpObjectAggregator` parse the request; malformed input is rejected early.
 3. **Sanitize:** inbound `X-Authenticated-*` headers are stripped so clients cannot impersonate an authenticated identity.
 4. **Normalize and route:** the path is normalized (traversal attempts rejected) and matched against the current `RouteTable` using virtual host and longest-prefix precedence.
 5. **Authenticate and authorize:** JWT or API key is verified and roles are checked against the route's requirements.
 6. **Rate limit:** the quota for the route and client is checked with an async Redis call; over-limit requests receive `429`.
 7. **Select a target:** the route's load balancer chooses among **healthy** targets.
 8. **Acquire a connection:** a keep-alive connection is taken from the pool for `(this EventLoop, target)`, or created if allowed, or queued.
 9. **Forward and relay:** the rewritten request goes upstream and the response is relayed back to the client; write-buffer watermarks apply backpressure so memory stays bounded.
10. **Fail safely:** timeouts, circuit breaker state and the retry policy decide whether to retry, fail over or return `502/503/504`.
11. **Record:** latency, status, in-flight and connection metrics are updated; the connection is returned to the pool or closed.

---

## 5. Tech stack

| Layer | Technology |
| --- | --- |
| Language / build | Java 21, Apache Maven 3.9+ (`./mvnw` multi-module reactor) |
| Networking | Netty 4.1.115.Final, Linux native `epoll` transport |
| Control plane | Spring Boot 3.4, Spring Data JPA |
| Persistence | PostgreSQL 16 |
| Messaging | Apache Kafka 3.9 (KRaft mode) |
| Rate limiting | Redis 7.4, Lettuce 6.4.2.RELEASE (async), Lua |
| Metrics | Micrometer, Prometheus v3.0.1, Grafana 11.4.0 |
| Config format | YAML (Jackson YAML) |
| Auth | JWT (HMAC-SHA256), API keys |
| Packaging | Docker (multi-stage, `eclipse-temurin:21-jre-jammy`), Docker Compose |
| JVM | Generational ZGC (`-XX:+UseZGC -XX:+ZGenerational`) |
| Load testing | [`oha`](https://github.com/hatoo/oha) |

---

## 6. Build phases

The project was built incrementally, and each phase was tagged in Git (`phase-0-done` through `phase-11-done`, culminating in `v1.0.0`).

| Phase | Focus | Key deliverables |
| --- | --- | --- |
| 0 | Architecture and setup | Maven multi-module reactor, Java 21, Git workflow with semantic tags, YAML config model |
| 1 | Non-blocking core proxy | Netty `ServerBootstrap`, `epoll`, zero-thread-hop design, pooled buffers, header rewriting |
| 2 | Observability and management | Micrometer/Prometheus metrics, management server (`/metrics`, `/health`, `/admin/config`) |
| 3 | Dynamic routing | Copy-on-write `ConfigSnapshot`, `RouteTable` precedence, path normalization, `oha` profiling |
| 4 | Upstream connection pooling | Per-`EventLoop` pools, keep-alive reuse, bounded queues, idle eviction, backpressure |
| 5 | Load balancing | Round-robin, weighted round-robin, least-connections, health-aware selection |
| 6 | Fault tolerance | Circuit breaker, idempotent retries, backoff with jitter, retry budget, per-route timeouts |
| 7 | Distributed rate limiting | Redis 7, Lettuce, atomic Lua token bucket, `429` with `X-RateLimit-*` and `Retry-After` |
| 8 | Edge authN/authZ | JWT (HMAC-SHA256), API keys, RBAC, header anti-spoofing |
| 9 | Control plane | Spring Boot admin API, PostgreSQL via JPA, Kafka event publishing |
| 10 | Control/data-plane sync | Kafka consumer, snapshot polling fallback, atomic hot-swap of the live route table |
| 11 | Packaging and deployment | Multi-stage Dockerfiles, ZGC tuning, graceful draining, Compose stack with Prometheus and Grafana, end-to-end benchmarks |

---

## 7. Repository structure

```
nettygate/
├── pom.xml                                 # Parent POM (Maven reactor)
├── mvnw / mvnw.cmd                         # Maven Wrapper
├── common/                                 # Shared immutable domain records & Kafka DTOs
├── gateway-core/                           # Netty data plane
│   ├── Dockerfile                          # Multi-stage ZGC runtime image
│   └── src/main/java/com/nettygate/gateway/
│       ├── server/                         # Bootstrap, pipeline, epoll & graceful drain
│       ├── routing/                        # ConfigHolder, RouteTable, path normalization
│       ├── pool/                           # Per-EventLoop upstream connection pools
│       ├── lb/                             # Round-robin, weighted, least-connections
│       ├── resilience/                     # Circuit breaker, retries, timeouts
│       ├── ratelimit/                      # Redis/Lettuce limiter, Lua token bucket
│       ├── security/                       # JWT, API key, RBAC, header sanitization
│       ├── sync/                           # ControlPlaneSyncClient (Kafka + polling)
│       ├── management/                     # /metrics, /health, /admin/config server
│       └── config/                         # YAML models & GatewayConfig loader
├── control-plane/                          # Spring Boot admin API
│   ├── Dockerfile
│   └── src/main/java/com/nettygate/controlplane/
├── test-backend/                           # Spring Boot upstream target with /chaos & /ping
├── deploy/
│   ├── docker-compose.yml                  # Full stack (infra + --profile full-stack)
│   ├── gateway-docker.yml                  # Containerized data-plane config
│   ├── prometheus/                         # Scrape config (:8081 & backends)
│   └── grafana/                            # Provisioned datasources and dashboards
├── benchmarks/
│   ├── scripts/                            # oha benchmark & E2E hot-swap scripts
│   └── results/                            # Recorded raw benchmark outputs
└── README.md
```

---

## 8. Getting started

### Prerequisites

* JDK 21 (Temurin recommended)
* Maven 3.9+ (or use the included `./mvnw` wrapper)
* Docker and Docker Compose
* [`oha`](https://github.com/hatoo/oha) (only for benchmarking)

### Run the full stack with Docker Compose

```bash
git clone https://github.com/armaanmulani/nettygate.git
cd nettygate

# Build all modules and run unit/integration tests
./mvnw test package

# Start gateway, control plane, PostgreSQL, Kafka, Redis, 3 backends, Prometheus and Grafana
docker compose -f deploy/docker-compose.yml --profile full-stack up -d --build

# Wait until all services are up (Kafka and PostgreSQL take a little while on first start)
docker compose -f deploy/docker-compose.yml --profile full-stack ps
```

### Verify it works

```bash
# Gateway health (management port)
curl -s http://localhost:8081/health

# Register an upstream group and route via the Control Plane
curl -X PUT http://localhost:8090/api/v1/upstreams/backends \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "backends",
    "loadBalancerAlgorithm": "ROUND_ROBIN",
    "targets": [
      {"id": "b1", "host": "backend-1", "port": 9001, "weight": 1},
      {"id": "b2", "host": "backend-2", "port": 9002, "weight": 1},
      {"id": "b3", "host": "backend-3", "port": 9003, "weight": 1}
    ]
  }'

curl -X PUT http://localhost:8090/api/v1/routes/api-ping \
  -H 'Content-Type: application/json' \
  -d '{
    "id": "api-ping",
    "host": "",
    "pathPrefix": "/api",
    "upstreamGroupName": "backends",
    "stripPrefix": true,
    "timeoutMs": 2000
  }'

# Send traffic through the gateway
curl -i http://localhost:8000/api/ping
```

Example response:

```http
HTTP/1.1 200 OK
Content-Type: application/json
Transfer-Encoding: chunked

{"status":"ok","instanceId":"backend-1","timestamp":"2026-12-09T17:26:12.418Z"}
```

### Default ports

| Service | Port | Purpose |
| --- | --- | --- |
| Gateway (data plane) | `8000` | Client HTTP/1.1 proxy traffic |
| Gateway management | `8081` | `/metrics`, `/health`, `/admin/config` |
| Control plane | `8090` | Spring Boot Admin REST API |
| Test backends (1–3) | `9001–9003` | Upstream target instances |
| PostgreSQL | `5432` | Persistent config store |
| Kafka | `9092` | Config change event bus (`nettygate.config.events`) |
| Redis | `6379` | Distributed token-bucket rate-limit state |
| Prometheus | `9090` | Metrics scraper and time-series store |
| Grafana | `3000` | Provisioned dashboards (login: `admin` / `admin`, local development only; change it for any shared deployment) |

### Stop

```bash
docker compose -f deploy/docker-compose.yml --profile full-stack down
```

---

## 9. Configuration

The gateway loads a YAML file at startup (from classpath `gateway.yml` or overridden via `GATEWAY_CONFIG`) and receives live updates from the control plane. Secrets (JWT signing key, API keys, database credentials) are injected via configuration/environment rather than committed to source control.

```yaml
server:
  port: 8000
  managementPort: 8081
  bossThreads: 1
  workerThreads: 4
  maxRequestBytes: 1048576
  connectTimeoutMs: 2000
  accessLogEnabled: false

pool:
  maxConnectionsPerEventLoop: 64
  maxPendingAcquires: 256
  maxIdleMs: 15000
  acquireTimeoutMs: 1000

redis:
  enabled: true
  host: redis
  port: 6379
  commandTimeoutMs: 50

controlPlane:
  enabled: true
  url: http://control-plane:8090
  kafkaBootstrapServers: kafka:29092
  kafkaTopic: nettygate.config.events
  pollIntervalMs: 2000

upstreamGroups:
  backends:
    name: backends
    loadBalancerAlgorithm: ROUND_ROBIN
    targets:
      - id: backend-1
        host: backend-1
        port: 9001
        weight: 1
      - id: backend-2
        host: backend-2
        port: 9002
        weight: 1
      - id: backend-3
        host: backend-3
        port: 9003
        weight: 1

routes:
  - id: api-ping
    host: ""
    pathPrefix: /api
    upstreamGroupName: backends
    stripPrefix: true
    timeoutMs: 2000
```

Securing a route with JWT/API-key RBAC, distributed rate limiting, and retry policies:

```yaml
security:
  jwtSecret: "${JWT_SECRET}"
  jwtIssuer: nettygate-auth
  apiKeys:
    svc-key-1:
      principalId: billing-service
      roles: [SERVICE, ADMIN]

routes:
  - id: orders-secure
    host: ""
    pathPrefix: /api/orders
    upstreamGroupName: backends
    stripPrefix: false
    timeoutMs: 2000
    maxRetries: 2
    authRequired: true
    requiredRoles: [USER, ADMIN]
    rateLimit:
      capacity: 200
      refillTokensPerSecond: 100
```

| Environment variable | Purpose |
| --- | --- |
| `GATEWAY_CONFIG` | Path to external YAML config file for `gateway-core` |
| `SPRING_DATASOURCE_URL` | PostgreSQL JDBC URL for `control-plane` |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address for `control-plane` |

---

## 10. Control plane API

The control plane persists configuration in PostgreSQL, builds a versioned `ConfigSnapshot`, and publishes a change event to the Kafka topic `nettygate.config.events`.

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `PUT` | `/api/v1/upstreams/{name}` | Create or update an upstream group and its targets |
| `PUT` | `/api/v1/routes/{id}` | Create or update a route and its policies |
| `DELETE` | `/api/v1/routes/{id}` | Remove a route and publish updated snapshot |
| `GET` | `/api/v1/config/snapshot` | Latest full snapshot (used for bootstrap and fallback polling) |

```bash
# Create or update an upstream group
curl -X PUT http://localhost:8090/api/v1/upstreams/backends \
  -H 'Content-Type: application/json' \
  -d '{
        "name": "backends",
        "loadBalancerAlgorithm": "LEAST_CONNECTIONS",
        "targets": [
          {"id": "b1", "host": "backend-1", "port": 9001, "weight": 1},
          {"id": "b2", "host": "backend-2", "port": 9002, "weight": 1}
        ]
      }'

# Create or update a route that uses it
curl -X PUT http://localhost:8090/api/v1/routes/api-ping \
  -H 'Content-Type: application/json' \
  -d '{
        "id": "api-ping",
        "host": "",
        "pathPrefix": "/api",
        "upstreamGroupName": "backends",
        "stripPrefix": true,
        "timeoutMs": 2000
      }'

# Inspect what the gateway is currently running
curl -s http://localhost:8081/admin/config
```

> The admin API and the management endpoints are intended for a private network. See [Limitations](#16-limitations).

### How a change reaches the gateway

1. The admin API validates and stores the change in PostgreSQL.
2. The control plane publishes an event to `nettygate.config.events`.
3. `ControlPlaneSyncClient` in each gateway node consumes the event and builds a new immutable `RouteTable`.
4. The node swaps it in atomically through an `AtomicReference`. Requests already in flight finish on the old snapshot, and new requests use the new one.
5. If Kafka is unavailable or events are missed, the gateway falls back to **polling** `/api/v1/config/snapshot` (every `2000 ms` in Docker / `5000 ms` default).

---

## 11. Feature deep dive

### 11.1 Non-blocking proxy core

* One `EventLoop` handles a client connection and its upstream connection, which avoids cross-thread handoffs and locking on the hot path.
* Direct buffers come from `PooledByteBufAllocator`; every inbound message is either forwarded or released, tracked with `ReferenceCountUtil`.
* Hop-by-hop headers are removed and `X-Forwarded-For`, `X-Forwarded-Proto` and related headers are added on the way upstream.
* Requests are aggregated with `HttpObjectAggregator` up to `maxRequestBytes` (`1 MiB` by default), which keeps per-request memory bounded.
* Upstream HTTP/1.1 responses are decoded via `HttpClientCodec` and `HttpObjectAggregator` (bounded by `maxRequestBytes`, `1 MiB` by default) before relaying back to the client channel.

### 11.2 Routing

* Routes match on virtual host and path prefix. A precedence comparator makes the result deterministic: exact host matches take precedence over wildcard/empty hosts, followed by longest path-prefix match.
* Paths are normalized before matching, and traversal sequences (`..`) are rejected so a request cannot escape its route.
* The routing table is immutable; updates build a new one and swap it in.

### 11.3 Connection pooling and backpressure

* Pools are partitioned by `(EventLoop, UpstreamTarget)`, so a pool is only ever touched by its own event loop thread and needs no locks.
* Pools enforce a maximum size (`32` default / `64` in Docker per event loop), a bounded queue of pending acquires (`128` default / `256` in Docker), and idle eviction (`15,000 ms`).
* Backpressure: when a destination channel is not writable (`WriteBufferWaterMark(32 KiB, 64 KiB)`), the source stops reading (`AUTO_READ` off) and resumes when writability returns. Memory stays bounded even with slow clients.

### 11.4 Load balancing

| Strategy | Behavior | Best for |
| --- | --- | --- |
| Round-robin | Rotates evenly through targets | Homogeneous backends |
| Weighted round-robin | Rotation proportional to weights | Mixed-capacity backends |
| Least-connections | Chooses the target with fewest in-flight requests | Variable request duration |

All strategies only consider **healthy** targets (targets whose circuit breaker is not `OPEN`).

### 11.5 Fault tolerance

* **Circuit breaker:** a sliding window (`20` calls, `10` minimum calls) tracks recent outcomes per target. Above the `50%` failure threshold the breaker opens (`OPEN` for `10,000 ms`), then allows `3` trial requests (`HALF_OPEN`) before closing again.
* **Retries:** only idempotent methods (`GET`, `HEAD`, `OPTIONS`, `PUT`, `DELETE`) are retried, up to `2` times by default, with exponential backoff (`25 ms` base, `250 ms` max) and jitter.
* **Retry budget:** a global budget caps retries at `20%` of traffic, so a failing backend cannot trigger a retry storm.
* **Timeouts:** each route has its own response timeout (`3,000 ms` default), enforced on the event loop scheduler.

### 11.6 Distributed rate limiting

* A token-bucket algorithm runs **inside Redis as a Lua script**, so the check-and-decrement is atomic across all gateway nodes.
* The Lettuce async client (`50 ms` command timeout) keeps the event loop non-blocking: the request continues when the Redis future completes.
* Quotas apply per route and per client (derived from authenticated principal ID or client IP). Rejected requests get `429 Too Many Requests` with `X-RateLimit-*` and `Retry-After` headers.
* When Redis is unreachable or exceeds the `50 ms` Lettuce command timeout, `RateLimitManager` fails open (allowing the request through while logging the Redis error) so an outage in the rate-limit store does not take down proxy traffic.

### 11.7 Authentication and authorization

* **JWT:** stateless verification using HMAC-SHA256.
* **API keys:** an alternative credential for service-to-service callers.
* **RBAC:** each route can require one or more roles.
* **Anti-spoofing:** any `X-Authenticated-*` headers sent by a client are removed before authentication; the gateway sets them itself after verifying credentials, so backends can trust them.

> Keep signing keys and API keys in environment variables or a secrets manager. Never commit them.

### 11.8 Graceful shutdown and draining

On `SIGTERM` the JVM shutdown hook marks `/health` unready (`503`), closes the server accept socket so no new TCP connections are accepted, waits `250 ms` for active in-flight requests to drain, closes all pooled upstream connections, and shuts down the worker and boss `EventLoopGroup`s cleanly.

### 11.9 JVM tuning

The `gateway-core` container runs with Generational ZGC (a low-pause collector) and container-aware heap sizing:

```
-XX:+UseZGC -XX:+ZGenerational -XX:MaxRAMPercentage=75.0 -Dio.netty.leakDetection.level=DISABLED
```

Netty leak detection is disabled in the container so it does not affect benchmark results; it is exercised in the integration tests (see [Testing](#14-testing)).

---

## 12. Observability

The gateway exposes a dedicated management server on port `8081` so monitoring is isolated from client traffic.

| Endpoint | Purpose |
| --- | --- |
| `/metrics` | Prometheus text format |
| `/health` | Liveness/readiness (`200` when active, `503` during graceful shutdown) |
| `/admin/config` | Currently active configuration snapshot and version |

**Tracked signals:** active connections, in-flight requests, request latency histograms, error counts, pool usage, rate-limit decisions, circuit breaker state.

| Metric | Type | Meaning |
| --- | --- | --- |
| `gateway_request_duration_seconds` | histogram | End-to-end latency and counts by `route` and `status_class` |
| `gateway_active_connections` | gauge | Open client connections |
| `gateway_inflight_requests` | gauge | Requests currently being processed |
| `gateway_pool_hits_total` | counter | Upstream requests served by an existing pooled connection |
| `gateway_pool_misses_total` | counter | Upstream requests requiring a new TCP connection |
| `gateway_pool_rejected_total` | counter | Requests rejected due to full pool / acquire timeout |

Prometheus (`:9090`) and Grafana (`:3000`) are provisioned automatically by the Compose stack with auto-loaded datasources and dashboards in `deploy/grafana/`.

---

## 13. Benchmarks

All load tests use [`oha`](https://github.com/hatoo/oha).

> **Note on test environment:** All benchmarks below were executed on a single local developer machine where `oha`, NettyGate, the control plane, Redis, Kafka, PostgreSQL, and the Spring Boot upstream backends shared the host CPU and loopback/Docker bridge network. Single-host numbers do not represent the capacity of an isolated multi-node deployment, and the load generator competes with the system under test for CPU. Treat them as indicative, relative measurements of gateway overhead, tail latency, connection reuse and live hot-reload behavior.

### 13.1 Test environment

| Item | Value |
| --- | --- |
| Machine | Lenovo V15 G3 IAP (x86_64 Linux) |
| Load generator location | Same host (`oha` over `localhost:8000`) |
| JDK / JVM flags | Temurin JDK 21 (`21.0.6`), `-XX:+UseZGC -XX:+ZGenerational -XX:MaxRAMPercentage=75.0` |
| Backends | 3 Spring Boot `test-backend` instances (`backend-1..3` on ports `9001–9003`) |
| Gateway worker threads | `4` `epoll` worker threads (`1` boss thread) |
| Raw outputs | `benchmarks/results/phase-3/` (B1) and `benchmarks/results/phase-11/` (`e2e-baseline.txt`, `e2e-hotswap.txt`, `prometheus-sample.txt`) |
| Date | December 2026 (`v1.0.0`) |

### 13.2 Method

* Warmed up the JVM and upstream connection pools before capturing steady-state runs (single steady-state capture per scenario in `benchmarks/results/phase-11/`).
* Paced the load at fixed request rates using `oha -q` (`1,000` and `500 req/s`) instead of running at maximum speed, and recorded `p50`, `p95`, `p99` and `p99.9`. `oha` remains a fixed-connection client, so at these low rates and sub-millisecond latencies queueing effects are small, but tail figures should be read as indicative.
* Saved raw `oha` outputs and Prometheus metric snapshots in `benchmarks/results/phase-11/`.

Commands used (`benchmarks/scripts/final_e2e.sh`):

```bash
# Baseline full-stack proxy throughput & latency (1,000 req/s for 20s, 64 concurrent connections)
oha -z 20s -q 1000 -c 64 http://localhost:8000/api/ping > benchmarks/results/phase-11/e2e-baseline.txt

# Live Control-Plane route hot-swap during active traffic (500 req/s for 10s, 32 concurrent connections)
oha -z 10s -q 500 -c 32 http://localhost:8000/dynamic/ping > benchmarks/results/phase-11/e2e-hotswap.txt &
LOAD_PID=$!
sleep 3

curl -s -X PUT http://localhost:8090/api/v1/routes/dynamic-ping \
  -H "Content-Type: application/json" \
  -d '{"id":"dynamic-ping","host":"","pathPrefix":"/dynamic","upstreamGroupName":"dynamic-backends","stripPrefix":true,"timeoutMs":1500}' > /dev/null

wait $LOAD_PID
```

### 13.3 B1: Gateway overhead (direct vs. proxied)

Measured on the Phase 3 build at `1,000 req/s` (`30,000` requests, `64` concurrent connections):

| Setup | Req/s | p50 | Success rate |
| --- | --- | --- | --- |
| Direct to backend | 1,000.0 req/s | 0.67 ms | 100.00% |
| Through NettyGate | 1,000.0 req/s | 0.93 ms | 100.00% |
| **Added by gateway** | n/a | **+0.26 ms** | n/a |

### 13.4 B2: Full-stack containerized end-to-end latency (Phase 11)

Measured through the full Docker Compose stack (`gateway-core` with ZGC + `epoll` -> `backend-1..3` round-robin) at a paced `1,000 req/s` for `20s` (`20,000` total requests, `64` concurrent connections):

| Concurrent connections | Target Req/s | Achieved Req/s | p50 | p95 | p99 | p99.9 | Success rate |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 64 | 1,000 | 1,000.04 | **0.89 ms** | **1.34 ms** | **1.91 ms** | **3.58 ms** | **100.00% (20,000 / 20,000)** |

This run measures latency at a fixed, moderate rate; it is not a maximum-throughput test. `p99.9` is derived from `20,000` samples, so it rests on roughly 20 requests in the tail.

### 13.5 B3: Upstream connection pool efficiency

Captured from `/metrics` (`:8081/metrics`) after `75,008` proxied requests across the containerized stack. The counters are cumulative since the gateway container started, and a "miss" is a new upstream TCP connection:

| Metric | Measured value |
| --- | --- |
| `gateway_pool_hits_total` | `74,238` |
| `gateway_pool_misses_total` | `770` |
| `gateway_pool_rejected_total` | `0` |
| **Effective connection reuse rate** | **98.97%** |

### 13.6 B4: Live hot-reload under load

A route update (`PUT /api/v1/routes/dynamic-ping`, updating `timeoutMs` to `1500` on `/dynamic` -> `dynamic-backends`) was issued to the Spring Boot control plane 3 seconds into a 10-second `oha` run (`500 req/s`, `5,000` requests, `32` concurrent connections), publishing an incremented `ConfigSnapshot` version over Kafka (`nettygate.config.events`) and swapping the `AtomicReference<RouteTable>` in `ConfigHolder` while traffic was active:

| Metric | Result |
| --- | --- |
| Load during the test | `500.19 req/s` for `10s` (`5,000` requests, `32` connections) |
| Requests completed (`HTTP 200`) | **5,000 / 5,000 (100.00%)** |
| Requests failed or dropped during the swap | **0** |
| Latency during live swap (`p50` / `p95` / `p99`) | **1.16 ms** / **1.67 ms** / **2.20 ms** |

### 13.7 What the numbers mean

In this single-host setup, NettyGate added about **0.26 ms** of median latency over calling a backend directly (Phase 3 build). In the containerized stack it handled a paced **1,000 req/s** with **0.89 ms p50** and **1.91 ms p99** and no failed requests. Per-`EventLoop` pools reused keep-alive connections for **98.97%** of upstream requests, and during a live route update through the control plane all **5,000 of 5,000** requests (32 concurrent connections) succeeded with a **2.20 ms p99**. These figures describe overhead and behavior at moderate load. They are not a maximum-throughput measurement, and the load generator shared the machine with the system under test.

<!-- OPTIONAL EXPERIMENTS: run any of these, fill in real numbers, then move them out of the comment (renumber headings as needed).

### B5: Throughput ceiling (step the offered rate until errors or latency climb)

for q in 2000 4000 8000 16000; do oha -z 30s -q \$q -c 128 http://localhost:8000/api/ping > benchmarks/results/phase-11/ceiling-\$q.txt done

| Offered req/s | Achieved req/s | p50 | p99 | Error rate |
| --- | --- | --- | --- | --- |
| 2,000 | TBD | TBD | TBD | TBD |
| 4,000 | TBD | TBD | TBD | TBD |
| 8,000 | TBD | TBD | TBD | TBD |
| 16,000 | TBD | TBD | TBD | TBD |

### B6: Backend failure under load (circuit breaker and retries)

oha -z 60s -q 1000 -c 64 http://localhost:8000/api/ping & sleep 20 && docker compose -f deploy/docker-compose.yml stop backend-2 wait

| Metric | Result |
| --- | --- |
| Errors during the first seconds after the backend stopped | TBD |
| Time until the circuit for that target opened | TBD |
| Success rate over the whole run | TBD |
| Retries as a share of total requests | TBD |
| Time to recover after the backend was restarted | TBD |

### B7: Rate-limit enforcement

Configured limit: TBD requests/second on the route.

| Offered load | Allowed (2xx) | Rejected (429) | Observed allowed rate vs. configured |
| --- | --- | --- | --- |
| TBD | TBD | TBD | TBD |

Repeat with two gateway nodes sharing one Redis to show the limit is global.

### B8: Reference point against Nginx on the same host

Same backends, same oha settings, Nginx configured as a plain round-robin reverse proxy.

| Proxy | p50 | p95 | p99 | Req/s achieved |
| --- | --- | --- | --- | --- |
| Nginx | TBD | TBD | TBD | TBD |
| NettyGate | TBD | TBD | TBD | TBD |

\-->

---

## 14. Testing

* **Unit & component tests (14 tests):** route precedence and path-traversal normalization, HTTP header rewriting, round-robin / weighted / least-connections load balancing, and `test-backend` chaos filter determinism.
* **Integration tests (8 tests):** end-to-end Netty HTTP/1.1 proxy with pooled connection reuse and zero `ByteBuf` leak detection, resilience retries/timeouts, Redis Lua rate limiting (`429` enforcement), JWT + API-key RBAC + header anti-spoofing, and live `ControlPlaneSyncClient` `RouteTable` hot-swapping.
* Run all **22** tests across the Maven reactor:

```bash
./mvnw test
```

---

## 15. Design decisions

| Decision | Why |
| --- | --- |
| Netty instead of a framework gateway | Full control over event loops, buffers, pooling and backpressure |
| Per-`EventLoop` partitioned pools | No locking on the hot path; each pool is accessed by exactly one thread |
| Copy-on-write config in an `AtomicReference` | Lock-free reads; atomic swaps so in-flight requests finish on a consistent snapshot |
| Control plane separated from data plane | The request path never waits on a database or message broker |
| Kafka events plus snapshot polling | Fast propagation normally, and self-healing if events are missed |
| Redis Lua token bucket | Atomic check-and-decrement across all gateway nodes |
| Bounded retries plus global retry budget | Prevents retry storms from amplifying an outage |
| Header sanitization at the edge | Backends can trust `X-Authenticated-*` headers |
| Generational ZGC | Low-pause collector chosen to keep tail latency stable |

---

## 16. Limitations

* HTTP/1.1 only (no HTTP/2, gRPC or WebSocket proxying)
* TLS termination is not implemented at the gateway layer (intended to sit behind a TLS terminator or internal mesh)
* Request bodies are buffered in memory (`HttpObjectAggregator`, `maxRequestBytes` = `1 MiB` by default); streaming of very large bodies is not supported
* The admin API (`:8090`) and the management endpoints (`:8081`) have no authentication of their own; run them on a private network only
* Single-region design; no global load balancing
* Rate limiting depends on Redis (`50 ms` Lettuce command timeout; fails open if Redis is unreachable or times out so transient store issues do not block traffic)
* Passive circuit-breaker health tracking only (no active background health probes yet)
* Benchmarks were run on a single local Linux host at paced rates of `500` to `1,000 req/s`; they show relative overhead and live hot-reload behavior, not maximum throughput or multi-node capacity

---

## 17. Roadmap

* \[ \] Power-of-two-choices and consistent-hash load balancing
* \[ \] Active health checks with ejection and re-admission
* \[ \] TLS termination and session resumption
* \[ \] HTTP/2 support
* \[ \] Distributed tracing (OpenTelemetry)
* \[ \] Throughput-ceiling and backend-failure benchmarks
* \[ \] Comparison benchmarks against Nginx and Spring Cloud Gateway on identical hardware
* \[ \] CI pipeline with automated tests

---

## 18. License and author

Released under the MIT License.

**Armaan Mulani**\
[GitHub](https://github.com/armaanmulani) | [LinkedIn](https://linkedin.com/in/armaanmulani) | armaan.mulani@outlook.com