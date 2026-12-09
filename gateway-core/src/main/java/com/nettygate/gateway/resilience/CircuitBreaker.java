package com.nettygate.gateway.resilience;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final String name;
    private final int windowSize;
    private final int minimumCalls;
    private final double failureRateThreshold;
    private final long openDurationNanos;
    private final int permittedHalfOpenCalls;

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    private final AtomicLong openedAtNanos = new AtomicLong(0L);
    private final AtomicInteger halfOpenInFlight = new AtomicInteger(0);
    private final AtomicInteger halfOpenSuccesses = new AtomicInteger(0);

    private final boolean[] window;
    private int windowIndex = 0;
    private int recordedCalls = 0;
    private int failureCount = 0;

    public CircuitBreaker(
            String name,
            int windowSize,
            int minimumCalls,
            double failureRateThreshold,
            long openDurationMs,
            int permittedHalfOpenCalls
    ) {
        this.name = name;
        this.windowSize = Math.max(4, windowSize);
        this.minimumCalls = Math.max(1, minimumCalls);
        this.failureRateThreshold = failureRateThreshold;
        this.openDurationNanos = TimeUnit.MILLISECONDS.toNanos(openDurationMs);
        this.permittedHalfOpenCalls = Math.max(1, permittedHalfOpenCalls);
        this.window = new boolean[this.windowSize];
    }

    public boolean tryAcquirePermission() {
        State current = state.get();
        if (current == State.CLOSED) {
            return true;
        }
        if (current == State.OPEN) {
            long elapsed = System.nanoTime() - openedAtNanos.get();
            if (elapsed >= openDurationNanos && state.compareAndSet(State.OPEN, State.HALF_OPEN)) {
                halfOpenInFlight.set(0);
                halfOpenSuccesses.set(0);
                return tryAcquireHalfOpenSlot();
            }
            return false;
        }
        return tryAcquireHalfOpenSlot();
    }

    private boolean tryAcquireHalfOpenSlot() {
        while (true) {
            int inFlight = halfOpenInFlight.get();
            if (inFlight >= permittedHalfOpenCalls) {
                return false;
            }
            if (halfOpenInFlight.compareAndSet(inFlight, inFlight + 1)) {
                return true;
            }
        }
    }

    public synchronized void onSuccess() {
        State current = state.get();
        if (current == State.HALF_OPEN) {
            halfOpenInFlight.decrementAndGet();
            if (halfOpenSuccesses.incrementAndGet() >= permittedHalfOpenCalls) {
                resetWindow();
                state.set(State.CLOSED);
            }
            return;
        }
        if (current == State.CLOSED) {
            recordOutcome(true);
        }
    }

    public synchronized void onFailure() {
        State current = state.get();
        if (current == State.HALF_OPEN) {
            halfOpenInFlight.decrementAndGet();
            openedAtNanos.set(System.nanoTime());
            state.set(State.OPEN);
            return;
        }
        if (current == State.CLOSED) {
            recordOutcome(false);
            if (recordedCalls >= minimumCalls) {
                double rate = (double) failureCount / recordedCalls;
                if (rate >= failureRateThreshold) {
                    openedAtNanos.set(System.nanoTime());
                    state.set(State.OPEN);
                }
            }
        }
    }

    private void recordOutcome(boolean success) {
        if (recordedCalls == windowSize && !window[windowIndex]) {
            failureCount--;
        }
        window[windowIndex] = success;
        if (!success) {
            failureCount++;
        }
        windowIndex = (windowIndex + 1) % windowSize;
        if (recordedCalls < windowSize) {
            recordedCalls++;
        }
    }

    private void resetWindow() {
        windowIndex = 0;
        recordedCalls = 0;
        failureCount = 0;
    }

    public State state() {
        return state.get();
    }

    public String name() {
        return name;
    }
}
