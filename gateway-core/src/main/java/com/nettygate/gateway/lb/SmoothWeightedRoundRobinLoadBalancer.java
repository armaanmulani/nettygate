package com.nettygate.gateway.lb;

import java.util.List;
import java.util.Optional;

/**
 * NGINX Smooth Weighted Round Robin (SWRR) implementation.
 * Prevents bursty traffic to high-weight backends while guaranteeing exact weight ratios.
 */
public final class SmoothWeightedRoundRobinLoadBalancer implements LoadBalancer {

    private static final class WeightedNode {
        final TargetStats stats;
        final int effectiveWeight;
        int currentWeight;

        WeightedNode(TargetStats stats) {
            this.stats = stats;
            this.effectiveWeight = Math.max(1, stats.target().weight());
            this.currentWeight = 0;
        }
    }

    private final List<WeightedNode> nodes;

    public SmoothWeightedRoundRobinLoadBalancer(List<TargetStats> targets) {
        this.nodes = targets.stream().map(WeightedNode::new).toList();
    }

    @Override
    public synchronized Optional<TargetStats> select(List<TargetStats> healthyCandidates, LoadBalancerContext context) {
        if (healthyCandidates.isEmpty()) {
            return Optional.empty();
        }
        if (healthyCandidates.size() == 1) {
            return Optional.of(healthyCandidates.getFirst());
        }

        WeightedNode best = null;
        int totalWeight = 0;

        for (WeightedNode node : nodes) {
            if (!healthyCandidates.contains(node.stats)) {
                continue;
            }
            node.currentWeight += node.effectiveWeight;
            totalWeight += node.effectiveWeight;
            if (best == null || node.currentWeight > best.currentWeight) {
                best = node;
            }
        }

        if (best == null) {
            return Optional.of(healthyCandidates.getFirst());
        }

        best.currentWeight -= totalWeight;
        return Optional.of(best.stats);
    }
}
