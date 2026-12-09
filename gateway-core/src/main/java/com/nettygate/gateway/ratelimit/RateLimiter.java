package com.nettygate.gateway.ratelimit;

import java.util.concurrent.CompletionStage;

public interface RateLimiter extends AutoCloseable {
    CompletionStage<RateLimitDecision> tryAcquire(String key);

    @Override
    default void close() {}
}
