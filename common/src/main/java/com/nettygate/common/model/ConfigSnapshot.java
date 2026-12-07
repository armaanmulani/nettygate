package com.nettygate.common.model;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record ConfigSnapshot(
        long version,
        Instant generatedAt,
        Map<String, UpstreamGroup> upstreamGroups,
        List<Route> routes
) {
    public ConfigSnapshot {
        upstreamGroups = upstreamGroups == null ? Map.of() : Map.copyOf(upstreamGroups);
        routes = routes == null ? List.of() : List.copyOf(routes);
    }
}