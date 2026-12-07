package com.nettygate.common.model;

public record RateLimitPolicy(
        boolean enabled,
        String strategy, // TOKEN_BUCKET, SLIDING_WINDOW, LOCAL
        int capacity,
        int refillTokensPerSecond,
        String keyType   // IP, HEADER
) {}