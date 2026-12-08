package com.nettygate.gateway.pool;

import com.nettygate.gateway.config.GatewayConfig.PoolConfig;
import com.nettygate.gateway.metrics.MetricsRegistry;
import io.netty.channel.EventLoop;
import io.netty.util.concurrent.Future;

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class UpstreamConnectionPool {

    private final PoolConfig poolConfig;
    private final int connectTimeoutMs;
    private final int maxResponseBytes;
    private final MetricsRegistry metrics;

    // Outer map keyed by EventLoop (at most N_workers entries); inner map accessed strictly on that EventLoop
    private final ConcurrentHashMap<EventLoop, Map<InetSocketAddress, EventLoopUpstreamPool>> partitions =
            new ConcurrentHashMap<>();

    public UpstreamConnectionPool(
            PoolConfig poolConfig,
            int connectTimeoutMs,
            int maxResponseBytes,
            MetricsRegistry metrics
    ) {
        this.poolConfig = poolConfig;
        this.connectTimeoutMs = connectTimeoutMs;
        this.maxResponseBytes = maxResponseBytes;
        this.metrics = metrics;
    }

    public Future<PooledConnection> acquire(EventLoop eventLoop, InetSocketAddress targetAddress) {
        Map<InetSocketAddress, EventLoopUpstreamPool> byTarget =
                partitions.computeIfAbsent(eventLoop, el -> new HashMap<>());

        EventLoopUpstreamPool pool = byTarget.computeIfAbsent(
                targetAddress,
                addr -> new EventLoopUpstreamPool(
                        eventLoop, addr, poolConfig, connectTimeoutMs, maxResponseBytes, metrics
                )
        );
        return pool.acquire();
    }

    public void closeAll() {
        partitions.forEach((eventLoop, byTarget) -> {
            if (eventLoop.inEventLoop()) {
                byTarget.values().forEach(EventLoopUpstreamPool::close);
            } else {
                eventLoop.execute(() -> byTarget.values().forEach(EventLoopUpstreamPool::close));
            }
        });
        partitions.clear();
    }
}