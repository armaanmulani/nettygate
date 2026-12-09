package com.nettygate.gateway.lb;

import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.gateway.config.GatewayConfig.CircuitBreakerConfig;
import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import com.nettygate.gateway.resilience.CircuitBreaker;
import com.nettygate.gateway.resilience.RetryBudget;

import java.util.List;
import java.util.Optional;
import java.util.Set;

public final class UpstreamCluster {

    private final String name;
    private final String algorithm;
    private final List<TargetStats> allTargets;
    private final LoadBalancer loadBalancer;
    private final CircuitBreaker circuitBreaker;
    private final RetryBudget retryBudget;

    public UpstreamCluster(UpstreamGroup group) {
        this(group, ResilienceConfig.defaults());
    }

    public UpstreamCluster(UpstreamGroup group, ResilienceConfig resilienceConfig) {
        this.name = group.name();
        this.algorithm = group.loadBalancerAlgorithm();
        this.allTargets = group.targets().stream().map(TargetStats::new).toList();
        this.loadBalancer = LoadBalancer.forAlgorithm(group.loadBalancerAlgorithm(), this.allTargets);

        ResilienceConfig res = resilienceConfig != null ? resilienceConfig : ResilienceConfig.defaults();
        CircuitBreakerConfig cb = res.circuitBreaker() != null
                ? res.circuitBreaker()
                : CircuitBreakerConfig.defaults();

        this.circuitBreaker = new CircuitBreaker(
                group.name(),
                cb.slidingWindowSize(),
                cb.minimumCalls(),
                cb.failureRateThreshold(),
                cb.openDurationMs(),
                cb.permittedHalfOpenCalls()
        );
        this.retryBudget = new RetryBudget(res.retryBudgetPercent(), 10);
    }

    public Optional<TargetStats> choose(LoadBalancerContext context) {
        return chooseExcluding(context, Set.of());
    }

    public Optional<TargetStats> chooseExcluding(LoadBalancerContext context, Set<String> excludedTargetIds) {
        if (allTargets.isEmpty()) {
            return Optional.empty();
        }

        List<TargetStats> candidates = excludedTargetIds.isEmpty()
                ? allTargets
                : allTargets.stream().filter(t -> !excludedTargetIds.contains(t.target().id())).toList();

        if (candidates.isEmpty()) {
            candidates = allTargets;
        }

        List<TargetStats> healthy = candidates.stream()
                .filter(TargetStats::isHealthy)
                .toList();

        List<TargetStats> effectivePool = (healthy.size() * 2 >= candidates.size() && !healthy.isEmpty())
                ? healthy
                : candidates;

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

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public RetryBudget retryBudget() {
        return retryBudget;
    }
}
