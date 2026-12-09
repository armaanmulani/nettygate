package com.nettygate.gateway.lb;

import java.util.List;
import java.util.Optional;

public interface LoadBalancer {

    Optional<TargetStats> select(List<TargetStats> candidates, LoadBalancerContext context);

    static LoadBalancer forAlgorithm(String algorithm, List<TargetStats> initialTargets) {
        if (algorithm == null || algorithm.isBlank()) {
            return new RoundRobinLoadBalancer();
        }
        return switch (algorithm.trim().toUpperCase()) {
            case "WEIGHTED_ROUND_ROBIN", "SWRR" -> new SmoothWeightedRoundRobinLoadBalancer(initialTargets);
            case "LEAST_CONNECTIONS", "P2C" -> new P2CLeastConnectionsLoadBalancer();
            case "CONSISTENT_HASH" -> new ConsistentHashLoadBalancer(initialTargets, 150);
            default -> new RoundRobinLoadBalancer();
        };
    }
}
