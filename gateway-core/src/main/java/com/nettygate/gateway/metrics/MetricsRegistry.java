package com.nettygate.gateway.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import static org.apache.kafka.common.utils.Sanitizer.sanitize;

public class MetricsRegistry {

    private final PrometheusMeterRegistry registry;
    private final LongAdder activeConnections = new LongAdder();
    private final LongAdder inFlightRequests = new LongAdder();
    private final Counter poolHits;
    private final Counter poolMisses;
    private final Counter poolRejected;

    public MetricsRegistry() {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        // Standard JVM & CPU binders
        new ClassLoaderMetrics().bindTo(registry);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmGcMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);

        registry.gauge("gateway_active_connections", activeConnections, LongAdder::sum);
        registry.gauge("gateway_inflight_requests", inFlightRequests, LongAdder::sum);
        this.poolHits = Counter.builder("gateway_pool_hits_total")
                .description("Upstream connection pool reuse hits")
                .register(registry);
        this.poolMisses = Counter.builder("gateway_pool_misses_total")
                .description("Upstream connection pool new socket dials")
                .register(registry);
        this.poolRejected = Counter.builder("gateway_pool_rejected_total")
                .description("Upstream connection pool exhausted rejections")
                .register(registry);
    }

    public void recordPoolHit() { poolHits.increment(); }
    public void recordPoolMiss() { poolMisses.increment(); }
    public void recordPoolRejected() { poolRejected.increment(); }

    public void connectionOpened() {
        activeConnections.increment();
    }

    public void connectionClosed() {
        activeConnections.decrement();
    }

    public void requestStarted() {
        inFlightRequests.increment();
    }

    public void recordRetry(String routeId) {
        Counter.builder("gateway_retries_total")
                .description("Total upstream retry attempts")
                .tag("route", sanitize(routeId))
                .register(registry)
                .increment();
    }

    public void recordTimeout(String routeId) {
        Counter.builder("gateway_timeouts_total")
                .description("Total upstream request timeouts")
                .tag("route", sanitize(routeId))
                .register(registry)
                .increment();
    }

    public void recordCircuitBreakerRejection(String clusterName) {
        Counter.builder("gateway_circuit_breaker_rejections_total")
                .description("Total requests rejected by an open circuit breaker")
                .tag("cluster", sanitize(clusterName))
                .register(registry)
                .increment();
    }

    public void recordRateLimit(String routeId, String result) {
        Counter.builder("gateway_ratelimit_requests_total")
                .description("Total requests evaluated by the rate limiter")
                .tag("route", sanitize(routeId))
                .tag("result", sanitize(result))
                .register(registry)
                .increment();
    }

    public void recordAuth(String routeId, String result) {
        Counter.builder("gateway_auth_requests_total")
                .description("Total requests evaluated by the authentication/authorization layer")
                .tag("route", sanitize(routeId))
                .tag("result", sanitize(result))
                .register(registry)
                .increment();
    }

    public void requestCompleted(String route, int statusCode, long durationNanos) {
        inFlightRequests.decrement();
        String statusClass = (statusCode / 100) + "xx";
        String boundedRoute = (route == null || route.isBlank()) ? "default" : route;

        Counter.builder("gateway_requests_total")
                .tag("route", boundedRoute)
                .tag("status", String.valueOf(statusCode))
                .tag("status_class", statusClass)
                .register(registry)
                .increment();

        if (statusCode >= 500) {
            Counter.builder("gateway_errors_total")
                    .tag("route", boundedRoute)
                    .tag("status", String.valueOf(statusCode))
                    .register(registry)
                    .increment();
        }

        Timer.builder("gateway_request_duration_seconds")
                .tag("route", boundedRoute)
                .tag("status_class", statusClass)
                .publishPercentileHistogram()
                .serviceLevelObjectives(
                        Duration.ofNanos(250_000),
                        Duration.ofNanos(500_000),
                        Duration.ofMillis(1),
                        Duration.ofMillis(2),
                        Duration.ofMillis(5),
                        Duration.ofMillis(10),
                        Duration.ofMillis(25),
                        Duration.ofMillis(50),
                        Duration.ofMillis(100),
                        Duration.ofMillis(250),
                        Duration.ofMillis(500),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5)
                )
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS);
    }

    public String scrape() {
        return registry.scrape();
    }

    public PrometheusMeterRegistry meterRegistry() {
        return registry;
    }
}