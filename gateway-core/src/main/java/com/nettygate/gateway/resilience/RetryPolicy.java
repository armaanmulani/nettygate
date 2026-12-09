package com.nettygate.gateway.resilience;

import io.netty.handler.codec.http.HttpMethod;

import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

public final class RetryPolicy {

    private static final Set<HttpMethod> IDEMPOTENT_METHODS = Set.of(
            HttpMethod.GET, HttpMethod.HEAD, HttpMethod.PUT, HttpMethod.DELETE, HttpMethod.OPTIONS
    );

    private RetryPolicy() {}

    public static boolean isIdempotent(HttpMethod method) {
        return method != null && IDEMPOTENT_METHODS.contains(method);
    }

    public static boolean isRetryableStatus(int statusCode) {
        return statusCode == 502 || statusCode == 503 || statusCode == 504;
    }

    public static long computeJitteredBackoffMs(int attemptNumber, long baseBackoffMs, long maxBackoffMs) {
        long exp = baseBackoffMs * (1L << Math.min(attemptNumber - 1, 10));
        long cap = Math.min(maxBackoffMs, exp);
        return cap <= 0L ? 0L : ThreadLocalRandom.current().nextLong(0L, cap + 1L);
    }
}
