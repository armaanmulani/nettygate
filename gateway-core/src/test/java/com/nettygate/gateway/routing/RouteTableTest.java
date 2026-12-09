package com.nettygate.gateway.routing;

import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class RouteTableTest {

    private ConfigSnapshot sampleSnapshot(long version, String v1Group) {
        UpstreamGroup g1 = new UpstreamGroup("group-a", "ROUND_ROBIN",
                List.of(new UpstreamTarget("t1", "127.0.0.1", 9001, 1)));
        UpstreamGroup g2 = new UpstreamGroup("group-b", "ROUND_ROBIN",
                List.of(new UpstreamTarget("t2", "127.0.0.1", 9002, 1)));

        List<Route> routes = List.of(
                new Route("root-route", "", "/", "group-a", false, 3000, null, null),
                new Route("api-route", "", "/api", "group-a", false, 3000, null, null),
                new Route("api-v1-route", "", "/api/v1", v1Group, true, 3000, null, null),
                new Route("vip-host-route", "vip.nettygate.local", "/api", "group-b", false, 3000, null, null)
        );
        return new ConfigSnapshot(version, Instant.now(), Map.of("group-a", g1, "group-b", g2), routes);
    }

    @Test
    void selectsLongestPrefixAndEnforcesSegmentBoundaries() {
        RouteTable table = RouteTable.fromSnapshot(sampleSnapshot(1L, "group-b"));

        // Longest prefix wins and stripPrefix removes "/api/v1"
        RouteMatch v1 = table.match("example.com", "/api/v1/users?active=true").orElseThrow();
        assertThat(v1.route().id()).isEqualTo("api-v1-route");
        assertThat(v1.upstreamCluster().name()).isEqualTo("group-b");
        assertThat(v1.rewrittenUri()).isEqualTo("/users?active=true");

        // Segment boundary: "/apiv2" must NOT match "/api", falls back to "/"
        RouteMatch boundary = table.match("example.com", "/apiv2/items").orElseThrow();
        assertThat(boundary.route().id()).isEqualTo("root-route");

        // Path traversal normalization: "/api/v1/../../apiv2" resolves to "/apiv2" -> root-route
        RouteMatch traversal = table.match("example.com", "/api/v1/../../apiv2").orElseThrow();
        assertThat(traversal.route().id()).isEqualTo("root-route");
    }

    @Test
    void specificHostTakesPrecedenceOverWildcard() {
        RouteTable table = RouteTable.fromSnapshot(sampleSnapshot(1L, "group-b"));

        RouteMatch vip = table.match("vip.nettygate.local:8000", "/api/orders").orElseThrow();
        assertThat(vip.route().id()).isEqualTo("vip-host-route");
        assertThat(vip.upstreamCluster().name()).isEqualTo("group-b");
    }

    @Test
    void supportsConcurrentReadsDuringAtomicSwaps() throws Exception {
        ConfigHolder holder = new ConfigHolder(sampleSnapshot(1L, "group-a"));
        AtomicBoolean failed = new AtomicBoolean(false);
        CountDownLatch stop = new CountDownLatch(1);

        ExecutorService readers = Executors.newFixedThreadPool(8);
        for (int i = 0; i < 8; i++) {
            readers.submit(() -> {
                while (stop.getCount() > 0) {
                    RouteMatch match = holder.current().match("localhost", "/api/v1/test").orElse(null);
                    if (match == null || !match.route().id().equals("api-v1-route")) {
                        failed.set(true);
                    }
                }
            });
        }

        for (long v = 2; v <= 500; v++) {
            holder.swap(sampleSnapshot(v, (v % 2 == 0) ? "group-b" : "group-a"));
        }

        stop.countDown();
        readers.shutdownNow();
        assertThat(failed.get()).isFalse();
        assertThat(holder.current().version()).isEqualTo(500L);
    }
}