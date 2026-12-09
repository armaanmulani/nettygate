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
        if (generatedAt == null) {
            generatedAt = Instant.now();
        }
        if (upstreamGroups == null) {
            upstreamGroups = Map.of();
        }
        if (routes == null) {
            routes = List.of();
        }
    }
}
