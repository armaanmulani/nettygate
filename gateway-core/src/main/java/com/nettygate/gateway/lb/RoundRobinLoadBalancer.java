package com.nettygate.gateway.lb;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public final class RoundRobinLoadBalancer implements LoadBalancer {

    private final AtomicInteger counter = new AtomicInteger(0);

    @Override
    public Optional<TargetStats> select(List<TargetStats> candidates, LoadBalancerContext context) {
        if (candidates.isEmpty()) {
            return Optional.empty();
        }
        int idx = Math.floorMod(counter.getAndIncrement(), candidates.size());
        return Optional.of(candidates.get(idx));
    }
}
