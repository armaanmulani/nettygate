package com.nettygate.gateway.ratelimit;

import com.nettygate.common.model.RateLimitPolicy;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.config.GatewayConfig.PoolConfig;
import com.nettygate.gateway.config.GatewayConfig.RedisConfig;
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
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimiterTest {

    @BeforeAll
    static void enableParanoidLeakDetection() {
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    }

    @Test
    void localTokenBucketAllowsBurstRejectsExcessAndRefills() throws Exception {
        LocalTokenBucketRateLimiter limiter = new LocalTokenBucketRateLimiter(10, 3);

        // 3 burst requests succeed immediately
        RateLimitDecision d1 = limiter.tryAcquire("client-a").toCompletableFuture().get(1, TimeUnit.SECONDS);
        RateLimitDecision d2 = limiter.tryAcquire("client-a").toCompletableFuture().get(1, TimeUnit.SECONDS);
        RateLimitDecision d3 = limiter.tryAcquire("client-a").toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertThat(d1.allowed()).isTrue();
        assertThat(d1.remaining()).isEqualTo(2);
        assertThat(d2.allowed()).isTrue();
        assertThat(d3.allowed()).isTrue();
        assertThat(d3.remaining()).isEqualTo(0);

        // 4th immediate request is rejected with Retry-After >= 1s
        RateLimitDecision rejected = limiter.tryAcquire("client-a").toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertThat(rejected.allowed()).isFalse();
        assertThat(rejected.remaining()).isEqualTo(0);
        assertThat(rejected.retryAfterSeconds()).isGreaterThanOrEqualTo(1L);

        // Separate key has its own independent bucket
        RateLimitDecision otherClient = limiter.tryAcquire("client-b").toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertThat(otherClient.allowed()).isTrue();

        // Wait 150ms -> at 10 tokens/sec, at least 1 token refills
        Thread.sleep(150L);
        RateLimitDecision refilled = limiter.tryAcquire("client-a").toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertThat(refilled.allowed()).isTrue();
    }

    @Test
    void redisSlidingWindowRespectsFailOpenAndFailClosedWhenRedisUnavailable() throws Exception {
        RedisSlidingWindowRateLimiter failOpenLimiter =
                new RedisSlidingWindowRateLimiter(null, "test:rl", 1000L, 10, true, 20L);
        RateLimitDecision openDecision = failOpenLimiter.tryAcquire("k1").toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertThat(openDecision.allowed()).isTrue();
        assertThat(openDecision.failOpenTriggered()).isTrue();

        RedisSlidingWindowRateLimiter failClosedLimiter =
                new RedisSlidingWindowRateLimiter(null, "test:rl", 1000L, 10, false, 20L);
        RateLimitDecision closedDecision = failClosedLimiter.tryAcquire("k1").toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertThat(closedDecision.allowed()).isFalse();
        assertThat(closedDecision.retryAfterSeconds()).isGreaterThanOrEqualTo(1L);
    }

    @Test
    void gatewayReturns429WithRateLimitHeadersAndZeroLeaks() throws Exception {
        HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        upstream.createContext("/api", exchange -> {
            byte[] body = "{\"status\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        upstream.start();

        UpstreamGroup group = new UpstreamGroup("rl-group", "ROUND_ROBIN", List.of(
                new UpstreamTarget("b1", "127.0.0.1", upstream.getAddress().getPort(), 1)
        ));

        RateLimitPolicy policy = new RateLimitPolicy("LOCAL", 2, 2, "HEADER", "X-Api-Key", true);
        GatewayConfig config = new GatewayConfig(
                new ServerConfig(0, 0, 1, 2, 1024 * 1024, 1000, false),
                PoolConfig.defaults(),
                ResilienceConfig.defaults(),
                new RedisConfig(false, "127.0.0.1", 6379, 50L),
                Map.of("rl-group", group),
                List.of(new Route("rl-route", "", "/api", "rl-group", false, 2000, null, policy))
        );

        GatewayServer gateway = new GatewayServer(config);
        int port = gateway.start();

        try {
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api"))
                    .header("X-Api-Key", "tenant-42")
                    .GET()
                    .build();

            // First 2 requests allowed
            HttpResponse<String> r1 = client.send(req, HttpResponse.BodyHandlers.ofString());
            assertThat(r1.statusCode()).isEqualTo(200);
            assertThat(r1.headers().firstValue("X-RateLimit-Limit")).contains("2");
            assertThat(r1.headers().firstValue("X-RateLimit-Remaining")).contains("1");

            HttpResponse<String> r2 = client.send(req, HttpResponse.BodyHandlers.ofString());
            assertThat(r2.statusCode()).isEqualTo(200);
            assertThat(r2.headers().firstValue("X-RateLimit-Remaining")).contains("0");

            // 3rd request rejected with 429 Too Many Requests + Retry-After
            HttpResponse<String> r3 = client.send(req, HttpResponse.BodyHandlers.ofString());
            assertThat(r3.statusCode()).isEqualTo(429);
            assertThat(r3.headers().firstValue("X-RateLimit-Limit")).contains("2");
            assertThat(r3.headers().firstValue("X-RateLimit-Remaining")).contains("0");
            assertThat(r3.headers().firstValue("Retry-After")).isPresent();
            assertThat(r3.body()).contains("rate_limit_exceeded");
        } finally {
            gateway.stop();
            upstream.stop(0);
        }
    }
}
