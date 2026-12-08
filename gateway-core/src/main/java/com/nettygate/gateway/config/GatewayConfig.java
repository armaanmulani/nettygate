package com.nettygate.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public record GatewayConfig(
        ServerConfig server,
        PoolConfig pool,
        Map<String, UpstreamGroup> upstreamGroups,
        List<Route> routes
) {
    public record ServerConfig(
            int port,
            int managementPort,
            int bossThreads,
            int workerThreads,
            int maxRequestBytes,
            int connectTimeoutMs,
            boolean accessLogEnabled
    ) {}

    public record PoolConfig(
            int maxConnectionsPerEventLoop,
            int maxPendingAcquires,
            long maxIdleMs,
            long acquireTimeoutMs
    ) {
        public static PoolConfig defaults() {
            return new PoolConfig(32, 128, 15_000L, 1_000L);
        }
    }

    public ConfigSnapshot toInitialSnapshot() {
        return new ConfigSnapshot(
                1L,
                Instant.now(),
                upstreamGroups != null ? upstreamGroups : Map.of(),
                routes != null ? routes : List.of()
        );
    }

    public static GatewayConfig load() {
        try {
            ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
            String externalPath = System.getenv("GATEWAY_CONFIG");
            GatewayConfig cfg;
            if (externalPath != null && !externalPath.isBlank()) {
                try (InputStream in = Files.newInputStream(Path.of(externalPath))) {
                    cfg = mapper.readValue(in, GatewayConfig.class);
                }
            } else {
                try (InputStream in = GatewayConfig.class.getResourceAsStream("/gateway.yml")) {
                    cfg = mapper.readValue(in, GatewayConfig.class);
                }
            }
            return applyEnvOverrides(cfg);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load gateway configuration", e);
        }
    }

    private static GatewayConfig applyEnvOverrides(GatewayConfig cfg) {
        int port = envInt("GATEWAY_PORT", cfg.server().port());
        int mgmtPort = envInt("MANAGEMENT_PORT", cfg.server().managementPort());
        boolean accessLog = Boolean.parseBoolean(
                System.getenv().getOrDefault("ACCESS_LOG_ENABLED", String.valueOf(cfg.server().accessLogEnabled()))
        );
        PoolConfig poolCfg = cfg.pool() != null ? cfg.pool() : PoolConfig.defaults();

        return new GatewayConfig(
                new ServerConfig(
                        port,
                        mgmtPort,
                        cfg.server().bossThreads(),
                        cfg.server().workerThreads(),
                        cfg.server().maxRequestBytes(),
                        cfg.server().connectTimeoutMs(),
                        accessLog
                ),
                poolCfg,
                cfg.upstreamGroups(),
                cfg.routes()
        );
    }

    private static int envInt(String key, int fallback) {
        String val = System.getenv(key);
        return (val != null && !val.isBlank()) ? Integer.parseInt(val) : fallback;
    }
}