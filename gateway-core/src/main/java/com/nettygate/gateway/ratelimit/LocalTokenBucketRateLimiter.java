package com.nettygate.gateway.ratelimit;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class LocalTokenBucketRateLimiter implements RateLimiter {

    private static final long SCALE = 1_000_000L; // micro-tokens for sub-millisecond precision

    private final int refillPerSecond;
    private final int burstCapacity;
    private final long maxScaledTokens;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public LocalTokenBucketRateLimiter(int refillPerSecond, int burstCapacity) {
        this.refillPerSecond = Math.max(1, refillPerSecond);
        this.burstCapacity = Math.max(1, burstCapacity);
        this.maxScaledTokens = this.burstCapacity * SCALE;
    }

    @Override
    public CompletionStage<RateLimitDecision> tryAcquire(String key) {
        Bucket bucket = buckets.computeIfAbsent(key, k -> new Bucket(maxScaledTokens, System.nanoTime()));
        long now = System.nanoTime();

        while (true) {
            long last = bucket.lastRefillNanos.get();
            long elapsedNanos = Math.max(0L, now - last);
            long added = (elapsedNanos * refillPerSecond * SCALE) / 1_000_000_000L;

            long currentTokens = bucket.scaledTokens.get();
            long refilled = Math.min(maxScaledTokens, currentTokens + added);

            if (refilled < SCALE) {
                long deficit = SCALE - refilled;
                long waitMs = Math.max(1L, (deficit * 1000L) / (refillPerSecond * SCALE));
                return CompletableFuture.completedFuture(RateLimitDecision.reject(burstCapacity, waitMs));
            }

            long nextTokens = refilled - SCALE;
            if (bucket.scaledTokens.compareAndSet(currentTokens, nextTokens)) {
                if (added > 0L) {
                    bucket.lastRefillNanos.compareAndSet(last, now);
                }
                int remaining = (int) (nextTokens / SCALE);
                return CompletableFuture.completedFuture(RateLimitDecision.allow(burstCapacity, remaining));
            }
        }
    }

    private static final class Bucket {
        final AtomicLong scaledTokens;
        final AtomicLong lastRefillNanos;

        Bucket(long initialTokens, long nowNanos) {
            this.scaledTokens = new AtomicLong(initialTokens);
            this.lastRefillNanos = new AtomicLong(nowNanos);
        }
    }
}
