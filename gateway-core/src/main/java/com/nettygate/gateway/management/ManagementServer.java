package com.nettygate.gateway.management;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.gateway.metrics.MetricsRegistry;
import com.nettygate.gateway.routing.ConfigHolder;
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
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ManagementServer {

    private static final Logger log = LoggerFactory.getLogger(ManagementServer.class);

    private final int port;
    private final MetricsRegistry metricsRegistry;
    private final ConfigHolder configHolder;
    private final ObjectMapper objectMapper;
    private final AtomicBoolean ready = new AtomicBoolean(false);
    private EventLoopGroup group;
    private Channel channel;

    public ManagementServer(int port, MetricsRegistry metricsRegistry, ConfigHolder configHolder) {
        this.port = port;
        this.metricsRegistry = metricsRegistry;
        this.configHolder = configHolder;
        this.objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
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
                        ch.pipeline().addLast(new HttpObjectAggregator(1024 * 1024));
                        ch.pipeline().addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
                                String uri = req.uri();
                                HttpMethod method = req.method();

                                if (HttpMethod.GET.equals(method) && "/metrics".equals(uri)) {
                                    sendResponse(ctx, HttpResponseStatus.OK,
                                            "text/plain; version=0.0.4; charset=utf-8",
                                            metricsRegistry.scrape());
                                } else if (HttpMethod.GET.equals(method) && "/health".equals(uri)) {
                                    boolean isReady = ready.get();
                                    HttpResponseStatus status = isReady
                                            ? HttpResponseStatus.OK
                                            : HttpResponseStatus.SERVICE_UNAVAILABLE;
                                    sendResponse(ctx, status, "application/json",
                                            isReady ? "{\"status\":\"UP\"}" : "{\"status\":\"DOWN\"}");
                                } else if (HttpMethod.POST.equals(method) && "/admin/config".equals(uri)) {
                                    handleConfigReload(ctx, req);
                                } else {
                                    sendResponse(ctx, HttpResponseStatus.NOT_FOUND, "application/json",
                                            "{\"error\":\"not_found\"}");
                                }
                            }
                        });
                    }
                });

        channel = bootstrap.bind(port).sync().channel();
        int boundPort = ((InetSocketAddress) channel.localAddress()).getPort();
        ready.set(true);
        log.info("ManagementServer started on port {} (/metrics, /health, /admin/config)", boundPort);
        return boundPort;
    }

    private void handleConfigReload(ChannelHandlerContext ctx, FullHttpRequest req) {
        try {
            byte[] bytes = new byte[req.content().readableBytes()];
            req.content().readBytes(bytes);

            ConfigSnapshot incoming = objectMapper.readValue(bytes, ConfigSnapshot.class);
            ConfigSnapshot normalized = new ConfigSnapshot(
                    incoming.version(),
                    incoming.generatedAt() != null ? incoming.generatedAt() : Instant.now(),
                    incoming.upstreamGroups(),
                    incoming.routes()
            );

            boolean swapped = configHolder.swap(normalized);
            long activeVersion = configHolder.current().version();
            String body = String.format("{\"swapped\":%b,\"activeVersion\":%d}", swapped, activeVersion);
            sendResponse(ctx, HttpResponseStatus.OK, "application/json", body);
        } catch (Exception e) {
            log.warn("Rejected invalid config reload payload: {}", e.getMessage());
            String errorJson = String.format("{\"error\":\"invalid_config\",\"message\":\"%s\"}",
                    e.getMessage() != null ? e.getMessage().replace("\"", "'") : "parse error");
            sendResponse(ctx, HttpResponseStatus.BAD_REQUEST, "application/json", errorJson);
        }
    }

    private static void sendResponse(ChannelHandlerContext ctx, HttpResponseStatus status, String contentType, String body) {
        byte[] payload = body.getBytes(StandardCharsets.UTF_8);
        FullHttpResponse resp = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1,
                status,
                Unpooled.wrappedBuffer(payload)
        );
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType);
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, payload.length);
        ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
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