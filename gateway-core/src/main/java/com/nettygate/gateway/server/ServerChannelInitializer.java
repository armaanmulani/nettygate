package com.nettygate.gateway.server;

import com.nettygate.gateway.metrics.MetricsRegistry;
import com.nettygate.gateway.metrics.RequestMetricsHandler;
import com.nettygate.gateway.proxy.FrontendHandler;
import com.nettygate.gateway.proxy.UpstreamConnector;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;

import java.net.InetSocketAddress;

public class ServerChannelInitializer extends ChannelInitializer<SocketChannel> {

    private final UpstreamConnector upstreamConnector;
    private final InetSocketAddress upstreamAddress;
    private final int maxRequestBytes;
    private final MetricsRegistry metricsRegistry;
    private final boolean accessLogEnabled;

    public ServerChannelInitializer(
            UpstreamConnector upstreamConnector,
            InetSocketAddress upstreamAddress,
            int maxRequestBytes,
            MetricsRegistry metricsRegistry,
            boolean accessLogEnabled
    ) {
        this.upstreamConnector = upstreamConnector;
        this.upstreamAddress = upstreamAddress;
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
        p.addLast("frontendHandler", new FrontendHandler(upstreamConnector, upstreamAddress));
    }
}