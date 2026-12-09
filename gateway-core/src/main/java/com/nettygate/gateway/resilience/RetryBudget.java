package com.nettygate.gateway.resilience;

import java.util.concurrent.atomic.AtomicLong;

public final class RetryBudget {

    private static final long SCALE = 1000L;
    private final long depositUnits;
    private final long maxCredits;
    private final AtomicLong credits;

    public RetryBudget(double retryRatio, int reserveTokens) {
        this.depositUnits = Math.max(1L, Math.round(retryRatio * SCALE));
        this.maxCredits = Math.max(reserveTokens, 10) * SCALE;
        this.credits = new AtomicLong(this.maxCredits);
    }

    public void onRequest() {
        credits.updateAndGet(cur -> Math.min(maxCredits, cur + depositUnits));
    }

    public boolean tryConsumeRetry() {
        while (true) {
            long cur = credits.get();
            if (cur < SCALE) {
                return false;
            }
            if (credits.compareAndSet(cur, cur - SCALE)) {
                return true;
            }
        }
    }
}
