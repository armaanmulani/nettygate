package com.nettygate.gateway.ratelimit;

import com.nettygate.common.model.RateLimitPolicy;
import com.nettygate.common.model.Route;
import com.nettygate.gateway.config.GatewayConfig.RedisConfig;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.netty.handler.codec.http.FullHttpRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

public final class RateLimitManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RateLimitManager.class);

    private final RedisConfig redisConfig;
    private final RedisClient redisClient;
    private final StatefulRedisConnection<String, String> redisConnection;
    private final RedisAsyncCommands<String, String> redisAsync;
    private final ConcurrentHashMap<String, RateLimiter> limiters = new ConcurrentHashMap<>();

    public RateLimitManager(RedisConfig redisConfig) {
        this.redisConfig = redisConfig != null ? redisConfig : RedisConfig.defaults();
        RedisClient client = null;
        StatefulRedisConnection<String, String> conn = null;
        RedisAsyncCommands<String, String> async = null;

        if (this.redisConfig.enabled()) {
            try {
                RedisURI uri = RedisURI.builder()
                        .withHost(this.redisConfig.host())
                        .withPort(this.redisConfig.port())
                        .withTimeout(Duration.ofMillis(this.redisConfig.commandTimeoutMs()))
                        .build();
                client = RedisClient.create(uri);
                conn = client.connect();
                async = conn.async();
                log.info("Connected to Redis rate-limit store at {}:{}", this.redisConfig.host(), this.redisConfig.port());
            } catch (Exception e) {
                log.warn("Redis unavailable at startup ({}:{}), REDIS rate limiters will use failOpen policy",
                        this.redisConfig.host(), this.redisConfig.port(), e);
            }
        }
        this.redisClient = client;
        this.redisConnection = conn;
        this.redisAsync = async;
    }

    public CompletionStage<RateLimitDecision> evaluate(Route route, FullHttpRequest request, String clientIp) {
        RateLimitPolicy policy = route.rateLimit();
        if (policy == null) {
            return CompletableFuture.completedFuture(null);
        }

        RateLimiter limiter = limiters.computeIfAbsent(
                buildCacheKey(route.id(), policy),
                k -> createLimiter(route.id(), policy)
        );
        String subjectKey = extractSubjectKey(policy, request, clientIp);
        return limiter.tryAcquire(subjectKey);
    }

    private RateLimiter createLimiter(String routeId, RateLimitPolicy policy) {
        if ("REDIS".equalsIgnoreCase(policy.mode())) {
            return new RedisSlidingWindowRateLimiter(
                    redisAsync,
                    "nettygate:rl:" + routeId,
                    1000L,
                    policy.requestsPerSecond(),
                    policy.failOpen(),
                    redisConfig.commandTimeoutMs()
            );
        }
        return new LocalTokenBucketRateLimiter(policy.requestsPerSecond(), policy.burstCapacity());
    }

    private static String buildCacheKey(String routeId, RateLimitPolicy p) {
        return routeId + ":" + p.mode() + ":" + p.requestsPerSecond() + ":" + p.burstCapacity() + ":" + p.failOpen();
    }

    private static String extractSubjectKey(RateLimitPolicy policy, FullHttpRequest request, String clientIp) {
        String keyType = policy.keyType();
        if ("HEADER".equalsIgnoreCase(keyType) && policy.headerName() != null) {
            String headerVal = request.headers().get(policy.headerName());
            return (headerVal != null && !headerVal.isBlank()) ? headerVal : "anonymous";
        }
        if ("ROUTE".equalsIgnoreCase(keyType)) {
            return "global";
        }
        return (clientIp != null && !clientIp.isBlank()) ? clientIp : "unknown";
    }

    @Override
    public void close() {
        limiters.values().forEach(RateLimiter::close);
        limiters.clear();
        if (redisConnection != null) {
            redisConnection.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }
}
