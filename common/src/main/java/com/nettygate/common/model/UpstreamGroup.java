package com.nettygate.common.model;

import java.util.List;

public record UpstreamGroup(
        String name,
        String loadBalancerAlgorithm,
        List<UpstreamTarget> targets
) {
    public UpstreamGroup {
        targets = targets == null ? List.of() : List.copyOf(targets);
    }
}