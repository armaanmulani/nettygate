package com.nettygate.gateway.ratelimit;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public final class RedisSlidingWindowRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisSlidingWindowRateLimiter.class);

    // KEYS[1] = rate limit key
    // ARGV[1] = windowMs, ARGV[2] = limit, ARGV[3] = nowMs, ARGV[4] = uniqueMember
    private static final String SLIDING_WINDOW_LUA = """
            local key = KEYS[1]
            local windowMs = tonumber(ARGV[1])
            local limit = tonumber(ARGV[2])
            local nowMs = tonumber(ARGV[3])
            local member = ARGV[4]

            redis.call('ZREMRANGEBYSCORE', key, '-inf', nowMs - windowMs)
            local count = redis.call('ZCARD', key)

            if count < limit then
                redis.call('ZADD', key, nowMs, member)
                redis.call('PEXPIRE', key, windowMs)
                return {1, limit - count - 1, 0}
            else
                local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
                local retryAfterMs = windowMs
                if oldest[2] ~= nil then
                    retryAfterMs = math.max(1, (tonumber(oldest[2]) + windowMs) - nowMs)
                end
                return {0, 0, retryAfterMs}
            end
            """;

    private final RedisAsyncCommands<String, String> redisAsync;
    private final String keyPrefix;
    private final long windowMs;
    private final int limit;
    private final boolean failOpen;
    private final long commandTimeoutMs;

    public RedisSlidingWindowRateLimiter(
            RedisAsyncCommands<String, String> redisAsync,
            String keyPrefix,
            long windowMs,
            int limit,
            boolean failOpen,
            long commandTimeoutMs
    ) {
        this.redisAsync = redisAsync;
        this.keyPrefix = keyPrefix;
        this.windowMs = Math.max(100L, windowMs);
        this.limit = Math.max(1, limit);
        this.failOpen = failOpen;
        this.commandTimeoutMs = Math.max(5L, commandTimeoutMs);
    }

    @Override
    public CompletionStage<RateLimitDecision> tryAcquire(String key) {
        if (redisAsync == null) {
            return java.util.concurrent.CompletableFuture.completedFuture(
                    failOpen ? RateLimitDecision.allowFailOpen(limit) : RateLimitDecision.reject(limit, windowMs)
            );
        }

        long nowMs = System.currentTimeMillis();
        String fullKey = keyPrefix + ":" + key;
        String member = nowMs + "-" + ThreadLocalRandom.current().nextLong();

        return redisAsync.<List<Long>>eval(
                        SLIDING_WINDOW_LUA,
                        ScriptOutputType.MULTI,
                        new String[]{fullKey},
                        String.valueOf(windowMs),
                        String.valueOf(limit),
                        String.valueOf(nowMs),
                        member
                )
                .toCompletableFuture()
                .orTimeout(commandTimeoutMs, TimeUnit.MILLISECONDS)
                .handle((res, err) -> {
                    if (err != null || res == null || res.size() < 3) {
                        log.warn("Redis rate limit evaluation failed [key={}, failOpen={}]", fullKey, failOpen, err);
                        return failOpen
                                ? RateLimitDecision.allowFailOpen(limit)
                                : RateLimitDecision.reject(limit, windowMs);
                    }
                    long allowed = res.get(0);
                    long remaining = res.get(1);
                    long retryAfterMs = res.get(2);
                    return allowed == 1L
                            ? RateLimitDecision.allow(limit, (int) remaining)
                            : RateLimitDecision.reject(limit, retryAfterMs);
                });
    }
}
