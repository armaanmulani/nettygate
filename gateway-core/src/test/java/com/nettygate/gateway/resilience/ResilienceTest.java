package com.nettygate.gateway.resilience;

import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.config.GatewayConfig.CircuitBreakerConfig;
import com.nettygate.gateway.config.GatewayConfig.PoolConfig;
import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import com.nettygate.gateway.config.GatewayConfig.ServerConfig;
import com.nettygate.gateway.server.GatewayServer;
import com.sun.net.httpserver.HttpServer;
import io.netty.util.ResourceLeakDetector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ResilienceTest {

    @BeforeAll
    static void enableParanoidLeakDetection() {
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    }

    @Test
    void circuitBreakerTransitionsThroughClosedOpenHalfOpenAndClosed() throws Exception {
        CircuitBreaker cb = new CircuitBreaker("test-cb", 10, 4, 0.50, 80L, 2);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);

        cb.onSuccess();
        cb.onSuccess();
        cb.onFailure();
        cb.onFailure();

        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(cb.tryAcquirePermission()).isFalse();

        Thread.sleep(110L);
        assertThat(cb.tryAcquirePermission()).isTrue();
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        assertThat(cb.tryAcquirePermission()).isTrue();
        assertThat(cb.tryAcquirePermission()).isFalse();

        cb.onSuccess();
        cb.onSuccess();
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void retryBudgetPreventsRetryAmplificationStorms() {
        RetryBudget budget = new RetryBudget(0.20, 10);
        int allowed = 0;
        for (int i = 0; i < 30; i++) {
            if (budget.tryConsumeRetry()) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(10);
    }

    @Test
    void retriesIdempotentGetAcrossBackendsAndEnforcesRouteTimeoutWithZeroLeaks() throws Exception {
        AtomicInteger b1Hits = new AtomicInteger();
        HttpServer failingUpstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        failingUpstream.createContext("/data", exchange -> {
            b1Hits.incrementAndGet();
            exchange.sendResponseHeaders(503, -1);
            exchange.close();
        });
        failingUpstream.createContext("/slow", exchange -> {
            try {
                Thread.sleep(400L);
            } catch (InterruptedException ignored) {}
            byte[] body = "late".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        failingUpstream.start();

        HttpServer healthyUpstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        healthyUpstream.createContext("/data", exchange -> {
            byte[] body = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        healthyUpstream.start();

        UpstreamGroup group = new UpstreamGroup("resilient-group", "ROUND_ROBIN", List.of(
                new UpstreamTarget("b1", "127.0.0.1", failingUpstream.getAddress().getPort(), 1),
                new UpstreamTarget("b2", "127.0.0.1", healthyUpstream.getAddress().getPort(), 1)
        ));
        UpstreamGroup slowGroup = new UpstreamGroup("slow-group", "ROUND_ROBIN", List.of(
                new UpstreamTarget("b1", "127.0.0.1", failingUpstream.getAddress().getPort(), 1)
        ));

        GatewayConfig config = new GatewayConfig(
                new ServerConfig(0, 0, 1, 2, 1024 * 1024, 1000, false),
                PoolConfig.defaults(),
                new ResilienceConfig(2000, 2, 5L, 20L, 0.50, CircuitBreakerConfig.defaults()),
                Map.of("resilient-group", group, "slow-group", slowGroup),
                List.of(
                        new Route("data-route", "", "/data", "resilient-group", false, 2000, null, null),
                        new Route("slow-route", "", "/slow", "slow-group", false, 120, null, null)
                )
        );

        GatewayServer gateway = new GatewayServer(config);
        int port = gateway.start();

        try {
            HttpClient client = HttpClient.newHttpClient();

            // 1. GET /data hits b1 (503) first, transparently retries onto b2 -> 200 OK
            HttpResponse<String> getResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/data")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(getResp.statusCode()).isEqualTo(200);
            assertThat(getResp.body()).isEqualTo("{\"ok\":true}");
            assertThat(b1Hits.get()).isEqualTo(1);

            // 2. GET /slow exceeds 120ms route timeout -> 504 Gateway Timeout
            HttpResponse<String> slowResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/slow")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(slowResp.statusCode()).isEqualTo(504);
            assertThat(slowResp.body()).contains("upstream_request_timeout");
        } finally {
            gateway.stop();
            failingUpstream.stop(0);
            healthyUpstream.stop(0);
        }
    }
}
