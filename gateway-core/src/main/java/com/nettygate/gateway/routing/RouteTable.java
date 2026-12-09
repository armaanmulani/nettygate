package com.nettygate.gateway.routing;

import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import com.nettygate.gateway.lb.UpstreamCluster;

import java.util.*;

/**
 * Immutable routing table built from a ConfigSnapshot.
 * Holds pre-built UpstreamClusters so all routes sharing a group share LB, circuit breaker, and outlier state.
 */
public final class RouteTable {

    private record CompiledRoute(
            Route route,
            String normalizedHost,
            String normalizedPrefix,
            UpstreamCluster upstreamCluster
    ) {}

    private final long version;
    private final Map<String, UpstreamCluster> clusters;
    private final List<CompiledRoute> compiledRoutes;

    private RouteTable(
            long version,
            Map<String, UpstreamCluster> clusters,
            List<CompiledRoute> compiledRoutes
    ) {
        this.version = version;
        this.clusters = Map.copyOf(clusters);
        this.compiledRoutes = List.copyOf(compiledRoutes);
    }

    public static RouteTable fromSnapshot(ConfigSnapshot snapshot) {
        return fromSnapshot(snapshot, ResilienceConfig.defaults());
    }

    public static RouteTable fromSnapshot(ConfigSnapshot snapshot, ResilienceConfig resilienceConfig) {
        ResilienceConfig effectiveResilience = resilienceConfig != null
                ? resilienceConfig
                : ResilienceConfig.defaults();

        Map<String, UpstreamGroup> groups = snapshot.upstreamGroups() != null
                ? snapshot.upstreamGroups()
                : Map.of();

        Map<String, UpstreamCluster> builtClusters = new LinkedHashMap<>();
        for (Map.Entry<String, UpstreamGroup> entry : groups.entrySet()) {
            builtClusters.put(entry.getKey(), new UpstreamCluster(entry.getValue(), effectiveResilience));
        }

        List<CompiledRoute> routes = snapshot.routes().stream()
                .map(r -> {
                    UpstreamCluster cluster = builtClusters.get(r.upstreamGroupName());
                    if (cluster == null) {
                        throw new IllegalArgumentException(
                                "Route '" + r.id() + "' references unknown upstreamGroup '" + r.upstreamGroupName() + "'"
                        );
                    }
                    String normHost = normalizeHost(r.host());
                    String normPrefix = PathNormalizer.normalizePrefix(r.pathPrefix());
                    return new CompiledRoute(r, normHost, normPrefix, cluster);
                })
                .sorted(Comparator
                        .comparing((CompiledRoute cr) -> cr.normalizedHost().isEmpty())
                        .thenComparing(
                                (CompiledRoute cr) -> cr.normalizedPrefix().length(),
                                Comparator.reverseOrder()
                        )
                )
                .toList();

        return new RouteTable(snapshot.version(), builtClusters, routes);
    }

    public Optional<RouteMatch> match(String hostHeader, String rawUri) {
        String reqHost = normalizeHost(hostHeader);
        String normPath = PathNormalizer.normalize(rawUri);

        for (CompiledRoute cr : compiledRoutes) {
            if (!cr.normalizedHost().isEmpty() && !cr.normalizedHost().equals(reqHost)) {
                continue;
            }
            if (matchesPrefix(normPath, cr.normalizedPrefix())) {
                String targetUri = cr.route().stripPrefix()
                        ? PathNormalizer.stripPrefix(rawUri, cr.normalizedPrefix())
                        : rawUri;
                return Optional.of(new RouteMatch(cr.route(), cr.upstreamCluster(), targetUri));
            }
        }
        return Optional.empty();
    }

    public long version() {
        return version;
    }

    public Map<String, UpstreamCluster> clusters() {
        return clusters;
    }

    private static boolean matchesPrefix(String normalizedPath, String normalizedPrefix) {
        if ("/".equals(normalizedPrefix)) {
            return true;
        }
        if (!normalizedPath.startsWith(normalizedPrefix)) {
            return false;
        }
        return normalizedPath.length() == normalizedPrefix.length()
                || normalizedPath.charAt(normalizedPrefix.length()) == '/';
    }

    private static String normalizeHost(String rawHost) {
        if (rawHost == null || rawHost.isBlank() || "*".equals(rawHost.trim())) {
            return "";
        }
        String h = rawHost.trim().toLowerCase(Locale.ROOT);
        int colonIdx = h.indexOf(':');
        return colonIdx >= 0 ? h.substring(0, colonIdx) : h;
    }
}
