package com.nettygate.common.model;

public record RateLimitPolicy(
        String mode,
        int requestsPerSecond,
        int burstCapacity,
        String keyType,
        String headerName,
        boolean failOpen
) {
    public RateLimitPolicy {
        if (mode == null || mode.isBlank()) {
            mode = "LOCAL";
        }
        if (requestsPerSecond <= 0) {
            requestsPerSecond = 100;
        }
        if (burstCapacity <= 0) {
            burstCapacity = requestsPerSecond;
        }
        if (keyType == null || keyType.isBlank()) {
            keyType = "CLIENT_IP";
        }
    }
}
