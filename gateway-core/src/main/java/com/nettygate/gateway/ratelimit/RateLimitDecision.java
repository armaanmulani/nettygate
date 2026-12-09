package com.nettygate.gateway.ratelimit;

public record RateLimitDecision(
        boolean allowed,
        int limit,
        int remaining,
        long retryAfterSeconds,
        boolean failOpenTriggered
) {
    public static RateLimitDecision allow(int limit, int remaining) {
        return new RateLimitDecision(true, limit, Math.max(0, remaining), 0L, false);
    }

    public static RateLimitDecision allowFailOpen(int limit) {
        return new RateLimitDecision(true, limit, 0, 0L, true);
    }

    public static RateLimitDecision reject(int limit, long retryAfterMs) {
        long retryAfterSec = Math.max(1L, (retryAfterMs + 999L) / 1000L);
        return new RateLimitDecision(false, limit, 0, retryAfterSec, false);
    }
}
