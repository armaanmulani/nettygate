package com.nettygate.gateway.lb;

import com.nettygate.common.model.UpstreamGroup;

import java.util.List;
import java.util.Optional;

public final class UpstreamCluster {

    private final String name;
    private final String algorithm;
    private final List<TargetStats> allTargets;
    private final LoadBalancer loadBalancer;

    public UpstreamCluster(UpstreamGroup group) {
        this.name = group.name();
        this.algorithm = group.loadBalancerAlgorithm();
        this.allTargets = group.targets().stream().map(TargetStats::new).toList();
        this.loadBalancer = LoadBalancer.forAlgorithm(group.loadBalancerAlgorithm(), this.allTargets);
    }

    public Optional<TargetStats> choose(LoadBalancerContext context) {
        if (allTargets.isEmpty()) {
            return Optional.empty();
        }

        List<TargetStats> healthy = allTargets.stream()
                .filter(TargetStats::isHealthy)
                .toList();

        // Panic threshold guard: if >50% of targets are ejected, route across all targets
        List<TargetStats> effectivePool = (healthy.size() * 2 >= allTargets.size() && !healthy.isEmpty())
                ? healthy
                : allTargets;

        return loadBalancer.select(effectivePool, context);
    }

    public String name() {
        return name;
    }

    public String algorithm() {
        return algorithm;
    }

    public List<TargetStats> targets() {
        return allTargets;
    }
}
