package com.nettygate.common.model;

public record Route(
        String id,
        String host,       // nullable/wildcard
        String pathPrefix,
        String upstreamGroupName,
        boolean stripPrefix,
        long timeoutMs,
        RateLimitPolicy rateLimitPolicy,
        RetryPolicy retryPolicy
) {}