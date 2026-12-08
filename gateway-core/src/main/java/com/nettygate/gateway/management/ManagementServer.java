package com.nettygate.gateway.management;

import com.nettygate.gateway.metrics.MetricsRegistry;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ManagementServer {

    private static final Logger log = LoggerFactory.getLogger(ManagementServer.class);

    private final int port;
    private final MetricsRegistry metricsRegistry;
    private final AtomicBoolean ready = new AtomicBoolean(false);
    private EventLoopGroup group;
    private Channel channel;

    public ManagementServer(int port, MetricsRegistry metricsRegistry) {
        this.port = port;
        this.metricsRegistry = metricsRegistry;
    }

    public int start() throws InterruptedException {
        group = new NioEventLoopGroup(1);
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(group)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new HttpServerCodec());
                        ch.pipeline().addLast(new HttpObjectAggregator(65536));
                        ch.pipeline().addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
                                String uri = req.uri();
                                if ("/metrics".equals(uri)) {
                                    byte[] payload = metricsRegistry.scrape().getBytes(StandardCharsets.UTF_8);
                                    FullHttpResponse resp = new DefaultFullHttpResponse(
                                            HttpVersion.HTTP_1_1,
                                            HttpResponseStatus.OK,
                                            Unpooled.wrappedBuffer(payload)
                                    );
                                    resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8");
                                    resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, payload.length);
                                    ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
                                } else if ("/health".equals(uri)) {
                                    boolean isReady = ready.get();
                                    HttpResponseStatus status = isReady ? HttpResponseStatus.OK : HttpResponseStatus.SERVICE_UNAVAILABLE;
                                    byte[] payload = (isReady ? "{\"status\":\"UP\"}" : "{\"status\":\"DOWN\"}").getBytes(StandardCharsets.UTF_8);
                                    FullHttpResponse resp = new DefaultFullHttpResponse(
                                            HttpVersion.HTTP_1_1,
                                            status,
                                            Unpooled.wrappedBuffer(payload)
                                    );
                                    resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
                                    resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, payload.length);
                                    ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
                                } else {
                                    FullHttpResponse resp = new DefaultFullHttpResponse(
                                            HttpVersion.HTTP_1_1,
                                            HttpResponseStatus.NOT_FOUND,
                                            Unpooled.EMPTY_BUFFER
                                    );
                                    resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 0);
                                    ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
                                }
                            }
                        });
                    }
                });

        channel = bootstrap.bind(port).sync().channel();
        int boundPort = ((InetSocketAddress) channel.localAddress()).getPort();
        ready.set(true);
        log.info("ManagementServer started on port {} (/metrics, /health)", boundPort);
        return boundPort;
    }

    public void setReady(boolean isReady) {
        ready.set(isReady);
    }

    public void stop() {
        ready.set(false);
        if (channel != null) {
            channel.close().syncUninterruptibly();
        }
        if (group != null) {
            group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }
}