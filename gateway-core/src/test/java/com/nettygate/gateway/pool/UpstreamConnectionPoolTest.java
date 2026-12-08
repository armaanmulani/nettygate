package com.nettygate.gateway.pool;

import com.nettygate.gateway.config.GatewayConfig.PoolConfig;
import com.nettygate.gateway.metrics.MetricsRegistry;
import com.sun.net.httpserver.HttpServer;
import io.netty.channel.EventLoop;
import io.netty.channel.nio.NioEventLoopGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UpstreamConnectionPoolTest {

    private HttpServer mockServer;
    private InetSocketAddress targetAddr;
    private NioEventLoopGroup group;
    private MetricsRegistry metrics;

    @BeforeEach
    void setUp() throws Exception {
        mockServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockServer.start();
        targetAddr = new InetSocketAddress("127.0.0.1", mockServer.getAddress().getPort());
        group = new NioEventLoopGroup(1);
        metrics = new MetricsRegistry();
    }

    @AfterEach
    void tearDown() {
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        mockServer.stop(0);
    }

    @Test
    void reusesHealthyIdleConnectionsAndEvictsExpiredOnes() throws Exception {
        PoolConfig cfg = new PoolConfig(4, 4, 150L, 500L);
        UpstreamConnectionPool pool = new UpstreamConnectionPool(cfg, 1000, 65536, metrics);
        EventLoop loop = group.next();

        // 1. First acquire -> miss (creates channel)
        PooledConnection c1 = loop.submit(() -> pool.acquire(loop, targetAddr)).get().get(2, TimeUnit.SECONDS);
        String firstChannelId = c1.channel().id().asLongText();
        loop.submit(() -> c1.release(true)).get();

        // 2. Second acquire immediately -> hit (exact same channel reused)
        PooledConnection c2 = loop.submit(() -> pool.acquire(loop, targetAddr)).get().get(2, TimeUnit.SECONDS);
        assertThat(c2.channel().id().asLongText()).isEqualTo(firstChannelId);
        loop.submit(() -> c2.release(true)).get();

        // 3. Wait past maxIdleMs (150ms) -> expired socket evicted, new channel created
        Thread.sleep(220L);
        PooledConnection c3 = loop.submit(() -> pool.acquire(loop, targetAddr)).get().get(2, TimeUnit.SECONDS);
        assertThat(c3.channel().id().asLongText()).isNotEqualTo(firstChannelId);
        loop.submit(() -> c3.release(false)).get();

        pool.closeAll();
    }

    @Test
    void enforcesMaxConnectionsAndRejectsWhenQueueFull() throws Exception {
        PoolConfig cfg = new PoolConfig(1, 0, 10_000L, 500L);
        UpstreamConnectionPool pool = new UpstreamConnectionPool(cfg, 1000, 65536, metrics);
        EventLoop loop = group.next();

        // Hold the sole allowed connection open
        PooledConnection leased = loop.submit(() -> pool.acquire(loop, targetAddr)).get().get(2, TimeUnit.SECONDS);

        // Second acquire with maxPendingAcquires=0 fails immediately with PoolExhaustedException
        assertThatThrownBy(() ->
                loop.submit(() -> pool.acquire(loop, targetAddr)).get().get(2, TimeUnit.SECONDS)
        ).isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(PoolExhaustedException.class);

        loop.submit(() -> leased.release(true)).get();
        pool.closeAll();
    }
}