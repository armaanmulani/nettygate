package com.nettygate.gateway.server;

import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import com.nettygate.gateway.metrics.MetricsRegistry;
import com.nettygate.gateway.metrics.RequestMetricsHandler;
import com.nettygate.gateway.pool.UpstreamConnectionPool;
import com.nettygate.gateway.proxy.FrontendHandler;
import com.nettygate.gateway.ratelimit.RateLimitManager;
import com.nettygate.gateway.routing.ConfigHolder;
import com.nettygate.gateway.security.AuthManager;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;

public class ServerChannelInitializer extends ChannelInitializer<SocketChannel> {

    private final UpstreamConnectionPool connectionPool;
    private final ConfigHolder configHolder;
    private final ResilienceConfig resilienceConfig;
    private final AuthManager authManager;
    private final RateLimitManager rateLimitManager;
    private final int maxRequestBytes;
    private final MetricsRegistry metricsRegistry;
    private final boolean accessLogEnabled;

    public ServerChannelInitializer(
            UpstreamConnectionPool connectionPool,
            ConfigHolder configHolder,
            ResilienceConfig resilienceConfig,
            AuthManager authManager,
            RateLimitManager rateLimitManager,
            int maxRequestBytes,
            MetricsRegistry metricsRegistry,
            boolean accessLogEnabled
    ) {
        this.connectionPool = connectionPool;
        this.configHolder = configHolder;
        this.resilienceConfig = resilienceConfig;
        this.authManager = authManager;
        this.rateLimitManager = rateLimitManager;
        this.maxRequestBytes = maxRequestBytes;
        this.metricsRegistry = metricsRegistry;
        this.accessLogEnabled = accessLogEnabled;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline p = ch.pipeline();
        p.addLast("httpCodec", new HttpServerCodec());
        p.addLast("expectContinue", new HttpServerExpectContinueHandler());
        p.addLast("aggregator", new HttpObjectAggregator(maxRequestBytes));
        p.addLast("metrics", new RequestMetricsHandler(metricsRegistry, accessLogEnabled));
        p.addLast("frontendHandler", new FrontendHandler(
                connectionPool,
                configHolder,
                resilienceConfig,
                authManager,
                rateLimitManager,
                metricsRegistry
        ));
    }
}
