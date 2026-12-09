package com.nettygate.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.nettygate.gateway.security.AuthManager;
import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public record GatewayConfig(
        ServerConfig server,
        PoolConfig pool,
        ResilienceConfig resilience,
        RedisConfig redis,
        SecurityConfig security,
        ControlPlaneConfig controlPlane,
        Map<String, UpstreamGroup> upstreamGroups,
        List<Route> routes
) {
    // Backward-compatible 7-arg constructor (Phase 9 tests)
    public GatewayConfig(
            ServerConfig server,
            PoolConfig pool,
            ResilienceConfig resilience,
            RedisConfig redis,
            SecurityConfig security,
            Map<String, UpstreamGroup> upstreamGroups,
            List<Route> routes
    ) {
        this(server, pool, resilience, redis, security, ControlPlaneConfig.defaults(), upstreamGroups, routes);
    }

    // Backward-compatible 6-arg constructor (Phase 8 tests)
    public GatewayConfig(
            ServerConfig server,
            PoolConfig pool,
            ResilienceConfig resilience,
            RedisConfig redis,
            Map<String, UpstreamGroup> upstreamGroups,
            List<Route> routes
    ) {
        this(server, pool, resilience, redis, SecurityConfig.defaults(), ControlPlaneConfig.defaults(), upstreamGroups, routes);
    }

    // Backward-compatible 5-arg constructor (Phase 7 tests)
    public GatewayConfig(
            ServerConfig server,
            PoolConfig pool,
            ResilienceConfig resilience,
            Map<String, UpstreamGroup> upstreamGroups,
            List<Route> routes
    ) {
        this(server, pool, resilience, RedisConfig.defaults(), SecurityConfig.defaults(), ControlPlaneConfig.defaults(), upstreamGroups, routes);
    }

    // Backward-compatible 4-arg constructor (Phase 5/6 integration tests)
    public GatewayConfig(
            ServerConfig server,
            PoolConfig pool,
            Map<String, UpstreamGroup> upstreamGroups,
            List<Route> routes
    ) {
        this(server, pool, ResilienceConfig.defaults(), RedisConfig.defaults(), SecurityConfig.defaults(), ControlPlaneConfig.defaults(), upstreamGroups, routes);
    }

    public RedisConfig redisOrDefault() {
        return redis != null ? redis : RedisConfig.defaults();
    }

    public SecurityConfig securityOrDefault() {
        return security != null ? security : SecurityConfig.defaults();
    }

    public ControlPlaneConfig controlPlaneOrDefault() {
        return controlPlane != null ? controlPlane : ControlPlaneConfig.defaults();
    }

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

    public record CircuitBreakerConfig(
            int slidingWindowSize,
            int minimumCalls,
            double failureRateThreshold,
            long openDurationMs,
            int permittedHalfOpenCalls
    ) {
        public static CircuitBreakerConfig defaults() {
            return new CircuitBreakerConfig(20, 10, 0.50, 10_000L, 3);
        }
    }

    public record ResilienceConfig(
            int defaultTimeoutMs,
            int maxRetries,
            long baseBackoffMs,
            long maxBackoffMs,
            double retryBudgetPercent,
            CircuitBreakerConfig circuitBreaker
    ) {
        public static ResilienceConfig defaults() {
            return new ResilienceConfig(
                    3000,
                    2,
                    25L,
                    250L,
                    0.20,
                    CircuitBreakerConfig.defaults()
            );
        }
    }

    public PoolConfig poolOrDefault() {
        return pool != null ? pool : PoolConfig.defaults();
    }

    public ResilienceConfig resilienceOrDefault() {
        return resilience != null ? resilience : ResilienceConfig.defaults();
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
        return load(System.getenv("GATEWAY_CONFIG"));
    }

    public static GatewayConfig load(String externalPath) {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        try {
            if (externalPath != null && !externalPath.isBlank()) {
                try (InputStream is = Files.newInputStream(Path.of(externalPath))) {
                    return mapper.readValue(is, GatewayConfig.class);
                }
            }
            try (InputStream is = GatewayConfig.class.getClassLoader().getResourceAsStream("gateway.yml")) {
                if (is == null) {
                    throw new IllegalStateException("gateway.yml not found on classpath");
                }
                return mapper.readValue(is, GatewayConfig.class);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load gateway configuration", e);
        }
    }
    public record RedisConfig(
            boolean enabled,
            String host,
            int port,
            long commandTimeoutMs
    ) {
        public static RedisConfig defaults() {
            return new RedisConfig(true, "127.0.0.1", 6379, 50L);
        }
    }

    public record SecurityConfig(
            String jwtSecret,
            String jwtIssuer,
            Map<String, AuthManager.ApiKeyPrincipal> apiKeys
    ) {
        public static SecurityConfig defaults() {
            return new SecurityConfig(
                    "nettygate-dev-secret-key-minimum-32-bytes!!",
                    "nettygate-auth",
                    Map.of()
            );
        }
    }

    public record ControlPlaneConfig(
            boolean enabled,
            String url,
            String kafkaBootstrapServers,
            String kafkaTopic,
            long pollIntervalMs
    ) {
        public static ControlPlaneConfig defaults() {
            return new ControlPlaneConfig(
                    false,
                    "http://localhost:8090",
                    "localhost:9092",
                    "nettygate.config.events",
                    5000L
            );
        }
    }
}
