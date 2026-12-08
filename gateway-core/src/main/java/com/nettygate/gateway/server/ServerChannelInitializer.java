package com.nettygate.gateway.server;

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

    public ServerChannelInitializer(
            UpstreamConnector upstreamConnector,
            InetSocketAddress upstreamAddress,
            int maxRequestBytes
    ) {
        this.upstreamConnector = upstreamConnector;
        this.upstreamAddress = upstreamAddress;
        this.maxRequestBytes = maxRequestBytes;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline p = ch.pipeline();
        p.addLast("httpCodec", new HttpServerCodec());
        p.addLast("expectContinue", new HttpServerExpectContinueHandler());
        p.addLast("aggregator", new HttpObjectAggregator(maxRequestBytes));
        p.addLast("frontendHandler", new FrontendHandler(upstreamConnector, upstreamAddress));
    }
}