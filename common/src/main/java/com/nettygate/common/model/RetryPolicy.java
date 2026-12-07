package com.nettygate.common.model;

import java.util.Set;

public record RetryPolicy(
        int maxAttempts,
        long perTryTimeoutMs,
        long initialBackoffMs,
        Set<Integer> retryableStatusCodes
) {
    public RetryPolicy {
        retryableStatusCodes = retryableStatusCodes == null ? Set.of(502, 503) : Set.copyOf(retryableStatusCodes);
    }
}