package com.nettygate.common.model;

public record UpstreamTarget(
        String id,
        String host,
        int port,
        int weight
) {
    public UpstreamTarget {
        if (weight <= 0) weight = 1;
    }
}