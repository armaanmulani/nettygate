package com.nettygate.gateway.proxy;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.*;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollSocketChannel;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;

import java.net.InetSocketAddress;

public class UpstreamConnector {

    private final int connectTimeoutMs;
    private final int maxResponseBytes;

    public UpstreamConnector(int connectTimeoutMs, int maxResponseBytes) {
        this.connectTimeoutMs = connectTimeoutMs;
        this.maxResponseBytes = maxResponseBytes;
    }

    /**
     * Opens an upstream connection bound to the exact same EventLoop as the client channel.
     */
    public ChannelFuture connect(EventLoop eventLoop, InetSocketAddress targetAddress, ChannelHandler backendHandler) {
        Class<? extends SocketChannel> channelClass = (eventLoop.parent() instanceof EpollEventLoopGroup)
                ? EpollSocketChannel.class
                : NioSocketChannel.class;

        Bootstrap bootstrap = new Bootstrap()
                .group(eventLoop)
                .channel(channelClass)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(32 * 1024, 64 * 1024))
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast("httpCodec", new HttpClientCodec());
                        p.addLast("aggregator", new HttpObjectAggregator(maxResponseBytes));
                        p.addLast("backendHandler", backendHandler);
                    }
                });

        return bootstrap.connect(targetAddress);
    }
}