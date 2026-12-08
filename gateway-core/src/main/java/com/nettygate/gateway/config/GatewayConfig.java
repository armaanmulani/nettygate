package com.nettygate.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

public record GatewayConfig(
        ServerConfig server,
        UpstreamConfig upstream
) {
    public record ServerConfig(
            int port,
            int managementPort,
            int bossThreads,
            int workerThreads,
            int maxRequestBytes,
            int connectTimeoutMs,
            boolean accessLogEnabled
    ) {
        public ServerConfig(
                int port,
                int managementPort,
                int bossThreads,
                int workerThreads,
                int maxRequestBytes
        ) {
            this(port, managementPort, bossThreads, workerThreads, maxRequestBytes, 5000, false);
        }
    }
    
    public record UpstreamConfig(
            String host,
            int port
    ) {}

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
        String upstreamHost = System.getenv().getOrDefault("UPSTREAM_HOST", cfg.upstream().host());
        int upstreamPort = envInt("UPSTREAM_PORT", cfg.upstream().port());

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
                new UpstreamConfig(upstreamHost, upstreamPort)
        );
    }

    private static int envInt(String key, int fallback) {
        String val = System.getenv(key);
        return (val != null && !val.isBlank()) ? Integer.parseInt(val) : fallback;
    }
}