package com.nettygate.gateway.lb;

import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class LoadBalancerTest {

    @Test
    void smoothWeightedRoundRobinDistributesEvenlyWithoutBursts() {
        List<TargetStats> targets = List.of(
                new TargetStats(new UpstreamTarget("A", "127.0.0.1", 9001, 5)),
                new TargetStats(new UpstreamTarget("B", "127.0.0.1", 9002, 1)),
                new TargetStats(new UpstreamTarget("C", "127.0.0.1", 9003, 1))
        );
        LoadBalancer lb = new SmoothWeightedRoundRobinLoadBalancer(targets);
        LoadBalancerContext ctx = new LoadBalancerContext(null, "10.0.0.1", "/ping");

        List<String> sequence = new ArrayList<>();
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < 7; i++) {
            String id = lb.select(targets, ctx).orElseThrow().target().id();
            sequence.add(id);
            counts.merge(id, 1, Integer::sum);
        }

        assertThat(counts).containsEntry("A", 5).containsEntry("B", 1).containsEntry("C", 1);
        assertThat(sequence).doesNotContainSequence("A", "A", "A", "A", "A");
    }

    @Test
    void p2cLeastConnectionsPrefersLessLoadedTarget() {
        TargetStats busy = new TargetStats(new UpstreamTarget("busy", "127.0.0.1", 9001, 1));
        TargetStats idle = new TargetStats(new UpstreamTarget("idle", "127.0.0.1", 9002, 1));
        for (int i = 0; i < 10; i++) {
            busy.onRequestStart();
        }

        LoadBalancer lb = new P2CLeastConnectionsLoadBalancer();
        LoadBalancerContext ctx = new LoadBalancerContext(null, "10.0.0.1", "/ping");

        for (int i = 0; i < 20; i++) {
            assertThat(lb.select(List.of(busy, idle), ctx).orElseThrow().target().id())
                    .isEqualTo("idle");
        }
    }

    @Test
    void consistentHashPinsSameKeyToSameBackend() {
        List<TargetStats> targets = List.of(
                new TargetStats(new UpstreamTarget("b1", "127.0.0.1", 9001, 1)),
                new TargetStats(new UpstreamTarget("b2", "127.0.0.1", 9002, 1)),
                new TargetStats(new UpstreamTarget("b3", "127.0.0.1", 9003, 1))
        );
        LoadBalancer lb = new ConsistentHashLoadBalancer(targets, 150);
        LoadBalancerContext user42 = new LoadBalancerContext("user-42", "10.0.0.1", "/profile");

        String firstTarget = lb.select(targets, user42).orElseThrow().target().id();
        for (int i = 0; i < 50; i++) {
            assertThat(lb.select(targets, user42).orElseThrow().target().id()).isEqualTo(firstTarget);
        }
    }

    @Test
    void passiveOutlierDetectionEjectsFailingTargetWithPanicGuard() {
        UpstreamGroup group = new UpstreamGroup("core", "ROUND_ROBIN", List.of(
                new UpstreamTarget("b1", "127.0.0.1", 9001, 1),
                new UpstreamTarget("b2", "127.0.0.1", 9002, 1)
        ));
        UpstreamCluster cluster = new UpstreamCluster(group);
        TargetStats b1 = cluster.targets().get(0);
        TargetStats b2 = cluster.targets().get(1);
        LoadBalancerContext ctx = new LoadBalancerContext(null, "10.0.0.1", "/ping");

        // 3 consecutive failures on b1 -> b1 ejected
        b1.onRequestStart(); b1.onRequestFailure();
        b1.onRequestStart(); b1.onRequestFailure();
        b1.onRequestStart(); b1.onRequestFailure();

        assertThat(b1.isHealthy()).isFalse();
        for (int i = 0; i < 10; i++) {
            assertThat(cluster.choose(ctx).orElseThrow().target().id()).isEqualTo("b2");
        }

        // Eject b2 as well -> Panic threshold (>50% unhealthy) prevents total blackout
        b2.onRequestStart(); b2.onRequestFailure();
        b2.onRequestStart(); b2.onRequestFailure();
        b2.onRequestStart(); b2.onRequestFailure();

        assertThat(cluster.choose(ctx)).isPresent();
    }
}
