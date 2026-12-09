package com.nettygate.common.model;

public record Route(
        String id,
        String host,
        String pathPrefix,
        String upstreamGroupName,
        boolean stripPrefix,
        long timeoutMs,
        String retryPolicy,
        RateLimitPolicy rateLimit
) {}
