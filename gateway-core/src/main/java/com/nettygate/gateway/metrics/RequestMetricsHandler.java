package com.nettygate.gateway.metrics;

import com.nettygate.gateway.util.RequestAttributes;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

public class RequestMetricsHandler extends ChannelDuplexHandler {

    private static final Logger accessLog = LoggerFactory.getLogger("ACCESS_LOG");

    private final MetricsRegistry metrics;
    private final boolean accessLogEnabled;

    public RequestMetricsHandler(MetricsRegistry metrics, boolean accessLogEnabled) {
        this.metrics = metrics;
        this.accessLogEnabled = accessLogEnabled;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        metrics.connectionOpened();
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        metrics.connectionClosed();
        super.channelInactive(ctx);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (msg instanceof FullHttpRequest req) {
            ctx.channel().attr(RequestAttributes.START_NANOS).set(System.nanoTime());
            ctx.channel().attr(RequestAttributes.METHOD).set(req.method().name());
            ctx.channel().attr(RequestAttributes.PATH).set(req.uri());
            ctx.channel().attr(RequestAttributes.ROUTE_ID).set("default");
            metrics.requestStarted();
        }
        super.channelRead(ctx, msg);
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof FullHttpResponse resp) {
            Long startNanos = ctx.channel().attr(RequestAttributes.START_NANOS).getAndSet(null);
            if (startNanos != null) {
                int status = resp.status().code();
                int bytes = resp.content() != null ? resp.content().readableBytes() : 0;
                String route = ctx.channel().attr(RequestAttributes.ROUTE_ID).get();
                String reqId = ctx.channel().attr(RequestAttributes.REQUEST_ID).get();
                String method = ctx.channel().attr(RequestAttributes.METHOD).get();
                String path = ctx.channel().attr(RequestAttributes.PATH).get();
                String upstream = ctx.channel().attr(RequestAttributes.UPSTREAM_ADDR).get();

                promise.addListener((ChannelFutureListener) future -> {
                    long durationNanos = System.nanoTime() - startNanos;
                    metrics.requestCompleted(route, status, durationNanos);

                    if (accessLogEnabled && accessLog.isInfoEnabled()) {
                        double durationMs = durationNanos / 1_000_000.0;
                        accessLog.info(
                                "{\"ts\":\"{}\",\"requestId\":\"{}\",\"method\":\"{}\",\"path\":\"{}\",\"route\":\"{}\",\"upstream\":\"{}\",\"status\":{},\"bytes\":{},\"durationMs\":{}}",
                                Instant.now(),
                                reqId != null ? reqId : "",
                                method != null ? method : "",
                                path != null ? path : "",
                                route != null ? route : "default",
                                upstream != null ? upstream : "",
                                status,
                                bytes,
                                String.format("%.3f", durationMs)
                        );
                    }
                });
            }
        }
        super.write(ctx, msg, promise);
    }
}