package com.nettygate.backend.model;

public record ChaosConfig(
        long extraLatencyMs,
        long jitterMs,
        double errorRatePercent,
        boolean healthy
) {
    public ChaosConfig {
        if (extraLatencyMs < 0) throw new IllegalArgumentException("extraLatencyMs cannot be negative");
        if (jitterMs < 0) throw new IllegalArgumentException("jitterMs cannot be negative");
        if (errorRatePercent < 0.0 || errorRatePercent > 100.0) {
            throw new IllegalArgumentException("errorRatePercent must be between 0 and 100");
        }
    }

    public static ChaosConfig normal() {
        return new ChaosConfig(0, 0, 0.0, true);
    }
}