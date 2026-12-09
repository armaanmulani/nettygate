package com.nettygate.common.model;

public record Route(
        String id,
        String host,
        String pathPrefix,
        String upstreamGroupName,
        boolean stripPrefix,
        long timeoutMs,
        String retryPolicy,
        RateLimitPolicy rateLimit,
        AuthPolicy auth
) {
    public Route(
            String id,
            String host,
            String pathPrefix,
            String upstreamGroupName,
            boolean stripPrefix,
            long timeoutMs,
            String retryPolicy
    ) {
        this(id, host, pathPrefix, upstreamGroupName, stripPrefix, timeoutMs, retryPolicy, null, null);
    }

    public Route(
            String id,
            String host,
            String pathPrefix,
            String upstreamGroupName,
            boolean stripPrefix,
            long timeoutMs,
            String retryPolicy,
            RateLimitPolicy rateLimit
    ) {
        this(id, host, pathPrefix, upstreamGroupName, stripPrefix, timeoutMs, retryPolicy, rateLimit, null);
    }
}
