package com.nettygate.gateway.server;

import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.management.ManagementServer;
import com.nettygate.gateway.metrics.MetricsRegistry;
import com.nettygate.gateway.pool.UpstreamConnectionPool;
import com.nettygate.gateway.ratelimit.RateLimitManager;
import com.nettygate.gateway.routing.ConfigHolder;
import com.nettygate.gateway.security.AuthManager;
import com.nettygate.gateway.config.GatewayConfig.ControlPlaneConfig;
import com.nettygate.gateway.sync.ControlPlaneSyncClient;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.*;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.ServerSocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public class GatewayServer {

    private static final Logger log = LoggerFactory.getLogger(GatewayServer.class);

    private final GatewayConfig config;
    private final MetricsRegistry metricsRegistry = new MetricsRegistry();
    private final ConfigHolder configHolder;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    private ManagementServer managementServer;
    private UpstreamConnectionPool connectionPool;
    private RateLimitManager rateLimitManager;
    private AuthManager authManager;
    private ControlPlaneSyncClient controlPlaneSyncClient;

    public GatewayServer(GatewayConfig config) {
        this.config = config;
        this.configHolder = new ConfigHolder(
                config.toInitialSnapshot(),
                config.resilienceOrDefault()
        );
    }

    public int start() throws InterruptedException {
        authManager = new AuthManager(config.securityOrDefault());
        managementServer = new ManagementServer(
                config.server().managementPort(),
                metricsRegistry,
                configHolder
        );
        managementServer.start();

        ControlPlaneConfig cpCfg = config.controlPlaneOrDefault();
        if (cpCfg.enabled()) {
            controlPlaneSyncClient = new ControlPlaneSyncClient(
                    configHolder,
                    cpCfg.url(),
                    cpCfg.kafkaBootstrapServers(),
                    cpCfg.kafkaTopic(),
                    cpCfg.pollIntervalMs()
            );
            controlPlaneSyncClient.start();
        }

        rateLimitManager = new RateLimitManager(config.redisOrDefault());

        boolean useEpoll = Epoll.isAvailable();
        int bossThreads = config.server().bossThreads();
        int workerThreads = config.server().workerThreads();

        bossGroup = useEpoll ? new EpollEventLoopGroup(bossThreads) : new NioEventLoopGroup(bossThreads);
        workerGroup = useEpoll ? new EpollEventLoopGroup(workerThreads) : new NioEventLoopGroup(workerThreads);

        Class<? extends ServerSocketChannel> serverChannelClass = useEpoll
                ? EpollServerSocketChannel.class
                : NioServerSocketChannel.class;

        connectionPool = new UpstreamConnectionPool(
                config.poolOrDefault(),
                config.server().connectTimeoutMs(),
                config.server().maxRequestBytes(),
                metricsRegistry
        );

        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(serverChannelClass)
                .option(ChannelOption.SO_BACKLOG, 4096)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(32 * 1024, 64 * 1024))
                .childHandler(new ServerChannelInitializer(
                        connectionPool,
                        configHolder,
                        config.resilienceOrDefault(),
                        authManager,
                        rateLimitManager,
                        config.server().maxRequestBytes(),
                        metricsRegistry,
                        config.server().accessLogEnabled()
                ));

        ChannelFuture bindFuture = bootstrap.bind(config.server().port()).sync();
        serverChannel = bindFuture.channel();
        int boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();

        log.info("NettyGate started on port {} [transport={}, routes={}, configVersion={}, maxPoolPerLoop={}]",
                boundPort,
                useEpoll ? "epoll" : "nio",
                config.routes().size(),
                configHolder.current().version(),
                config.poolOrDefault().maxConnectionsPerEventLoop());
        return boundPort;
    }

    public ConfigHolder configHolder() {
        return configHolder;
    }

    public void stop() {
        log.info("Shutting down NettyGate (draining active connections)...");
        if (managementServer != null) {
            managementServer.setReady(false);
        }
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        try {
            Thread.sleep(250);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (connectionPool != null) {
            connectionPool.closeAll();
        }
        if (rateLimitManager != null) {
            rateLimitManager.close();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(100, 5000, TimeUnit.MILLISECONDS).syncUninterruptibly();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully(0, 2000, TimeUnit.MILLISECONDS).syncUninterruptibly();
        }
        if (managementServer != null) {
            managementServer.stop();
        }
        if (controlPlaneSyncClient != null) {
            controlPlaneSyncClient.close();
            controlPlaneSyncClient = null;
        }
        log.info("NettyGate stopped cleanly.");
    }
}
