package com.nettygate.gateway.routing;

import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Immutable routing table built from a ConfigSnapshot.
 * Safe for lock-free concurrent reads across all Netty EventLoop threads.
 */
public final class RouteTable {

    private record CompiledRoute(
            Route route,
            String normalizedHost,   // empty string means wildcard
            String normalizedPrefix,
            UpstreamGroup upstreamGroup
    ) {}

    private final long version;
    private final List<CompiledRoute> compiledRoutes;

    private RouteTable(long version, List<CompiledRoute> compiledRoutes) {
        this.version = version;
        this.compiledRoutes = List.copyOf(compiledRoutes);
    }

    public static RouteTable fromSnapshot(ConfigSnapshot snapshot) {
        Map<String, UpstreamGroup> groups = snapshot.upstreamGroups();

        List<CompiledRoute> routes = snapshot.routes().stream()
                .map(r -> {
                    UpstreamGroup group = groups.get(r.upstreamGroupName());
                    if (group == null) {
                        throw new IllegalArgumentException(
                                "Route '" + r.id() + "' references unknown upstreamGroup '" + r.upstreamGroupName() + "'"
                        );
                    }
                    String normHost = normalizeHost(r.host());
                    String normPrefix = PathNormalizer.normalizePrefix(r.pathPrefix());
                    return new CompiledRoute(r, normHost, normPrefix, group);
                })
                // Sort by: 1) specific host before wildcard, 2) longest pathPrefix first
                .sorted(Comparator
                        .comparing((CompiledRoute cr) -> cr.normalizedHost().isEmpty())
                        .thenComparing(cr -> cr.normalizedPrefix().length(), Comparator.reverseOrder())
                )
                .toList();

        return new RouteTable(snapshot.version(), routes);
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
                return Optional.of(new RouteMatch(cr.route(), cr.upstreamGroup(), targetUri));
            }
        }
        return Optional.empty();
    }

    public long version() {
        return version;
    }

    private static boolean matchesPrefix(String normalizedPath, String normalizedPrefix) {
        if ("/".equals(normalizedPrefix)) {
            return true;
        }
        if (!normalizedPath.startsWith(normalizedPrefix)) {
            return false;
        }
        // Enforce segment boundary: "/api" matches "/api" or "/api/users", NOT "/apiv2"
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