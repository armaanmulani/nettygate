package com.nettygate.gateway.lb;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Ketama-style Consistent Hashing ring with virtual nodes.
 * Uses X-Hash-Key if present, falling back to clientIp, then requestPath.
 */
public final class ConsistentHashLoadBalancer implements LoadBalancer {

    private final NavigableMap<Integer, TargetStats> ring = new TreeMap<>();

    public ConsistentHashLoadBalancer(List<TargetStats> targets, int virtualNodesPerTarget) {
        for (TargetStats stats : targets) {
            int weightMultiplier = Math.max(1, stats.target().weight());
            int vnodes = virtualNodesPerTarget * weightMultiplier;
            for (int i = 0; i < vnodes; i++) {
                String vnodeKey = stats.target().id() + "#" + i;
                ring.put(fnv1a32(vnodeKey), stats);
            }
        }
    }

    @Override
    public Optional<TargetStats> select(List<TargetStats> healthyCandidates, LoadBalancerContext context) {
        if (healthyCandidates.isEmpty() || ring.isEmpty()) {
            return Optional.empty();
        }

        String key = resolveKey(context);
        int hash = fnv1a32(key);

        Set<TargetStats> healthySet = new HashSet<>(healthyCandidates);
        Map.Entry<Integer, TargetStats> entry = ring.ceilingEntry(hash);
        if (entry == null) {
            entry = ring.firstEntry();
        }

        // Walk clockwise around the ring until we find a non-ejected target
        TargetStats candidate = entry.getValue();
        if (healthySet.contains(candidate)) {
            return Optional.of(candidate);
        }

        for (TargetStats next : ring.tailMap(entry.getKey(), false).values()) {
            if (healthySet.contains(next)) {
                return Optional.of(next);
            }
        }
        for (TargetStats next : ring.headMap(entry.getKey(), true).values()) {
            if (healthySet.contains(next)) {
                return Optional.of(next);
            }
        }
        return Optional.of(healthyCandidates.getFirst());
    }

    private static String resolveKey(LoadBalancerContext ctx) {
        if (ctx.hashKey() != null && !ctx.hashKey().isBlank()) {
            return ctx.hashKey();
        }
        if (ctx.clientIp() != null && !ctx.clientIp().isBlank()) {
            return ctx.clientIp();
        }
        return ctx.requestPath() != null ? ctx.requestPath() : "default";
    }

    // 32-bit FNV-1a hash (fast, zero-allocation, uniform distribution)
    static int fnv1a32(String input) {
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        int hash = 0x811c9dc5;
        for (byte b : bytes) {
            hash ^= (b & 0xff);
            hash *= 0x01000193;
        }
        return hash;
    }
}
