package com.nettygate.gateway.lb;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Power of Two Choices (P2C) Least-Connections load balancer.
 * Samples two random healthy targets in O(1) and routes to the one with fewer active requests.
 */
public final class P2CLeastConnectionsLoadBalancer implements LoadBalancer {

    @Override
    public Optional<TargetStats> select(List<TargetStats> candidates, LoadBalancerContext context) {
        int size = candidates.size();
        if (size == 0) {
            return Optional.empty();
        }
        if (size == 1) {
            return Optional.of(candidates.getFirst());
        }

        ThreadLocalRandom rng = ThreadLocalRandom.current();
        int idx1 = rng.nextInt(size);
        int idx2 = rng.nextInt(size - 1);
        if (idx2 >= idx1) {
            idx2++;
        }

        TargetStats first = candidates.get(idx1);
        TargetStats second = candidates.get(idx2);
        return Optional.of(first.activeRequests() <= second.activeRequests() ? first : second);
    }
}
