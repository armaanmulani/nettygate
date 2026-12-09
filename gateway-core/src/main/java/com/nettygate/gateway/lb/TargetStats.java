package com.nettygate.gateway.lb;

import com.nettygate.common.model.UpstreamTarget;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public final class TargetStats {

    private static final int CONSECUTIVE_ERROR_THRESHOLD = 3;
    private static final long BASE_EJECTION_NANOS = TimeUnit.SECONDS.toNanos(10);
    private static final long MAX_EJECTION_NANOS = TimeUnit.SECONDS.toNanos(60);

    private final UpstreamTarget target;
    private final LongAdder inFlight = new LongAdder();
    private final AtomicInteger consecutiveErrors = new AtomicInteger(0);
    private final AtomicInteger ejectionCount = new AtomicInteger(0);
    private final AtomicLong ejectedUntilNanos = new AtomicLong(0L);

    public TargetStats(UpstreamTarget target) {
        this.target = target;
    }

    public UpstreamTarget target() {
        return target;
    }

    public void onRequestStart() {
        inFlight.increment();
    }

    public void onRequestSuccess() {
        inFlight.decrement();
        consecutiveErrors.set(0);
    }

    public void onRequestFailure() {
        inFlight.decrement();
        int errors = consecutiveErrors.incrementAndGet();
        if (errors >= CONSECUTIVE_ERROR_THRESHOLD) {
            consecutiveErrors.set(0);
            int count = ejectionCount.incrementAndGet();
            long backoff = Math.min(BASE_EJECTION_NANOS * count, MAX_EJECTION_NANOS);
            ejectedUntilNanos.set(System.nanoTime() + backoff);
        }
    }

    public boolean isHealthy() {
        long until = ejectedUntilNanos.get();
        if (until == 0L) {
            return true;
        }
        if (System.nanoTime() >= until) {
            ejectedUntilNanos.compareAndSet(until, 0L);
            return true;
        }
        return false;
    }

    public long activeRequests() {
        return Math.max(0L, inFlight.sum());
    }
}
