package com.nettygate.gateway.proxy;

import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.lb.LoadBalancerContext;
import com.nettygate.gateway.lb.TargetStats;
import com.nettygate.gateway.pool.PoolExhaustedException;
import com.nettygate.gateway.pool.PooledConnection;
import com.nettygate.gateway.pool.UpstreamConnectionPool;
import com.nettygate.gateway.routing.ConfigHolder;
import com.nettygate.gateway.routing.RouteMatch;
import com.nettygate.gateway.routing.RouteTable;
import com.nettygate.gateway.util.RequestAttributes;
import io.netty.channel.*;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.*;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.Optional;

public class FrontendHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final Logger log = LoggerFactory.getLogger(FrontendHandler.class);

    private final UpstreamConnectionPool connectionPool;
    private final ConfigHolder configHolder;
    private PooledConnection activeConnection;

    public FrontendHandler(UpstreamConnectionPool connectionPool, ConfigHolder configHolder) {
        super(false);
        this.connectionPool = connectionPool;
        this.configHolder = configHolder;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        if (request.decoderResult().isFailure()) {
            ReferenceCountUtil.release(request);
            ErrorResponses.sendAndClose(
                    ctx.channel(),
                    HttpResponseStatus.BAD_REQUEST,
                    "bad_request",
                    "Malformed HTTP request",
                    null
            );
            return;
        }

        boolean keepClientAlive = HttpUtil.isKeepAlive(request);
        String clientIp = extractClientIp(ctx.channel().remoteAddress());
        String requestId = HttpHeaderRewriter.rewriteRequest(request, clientIp, "http");
        ctx.channel().attr(RequestAttributes.REQUEST_ID).set(requestId);

        RouteTable table = configHolder.current();
        String hostHeader = request.headers().get(HttpHeaderNames.HOST);
        Optional<RouteMatch> matchOpt = table.match(hostHeader, request.uri());

        if (matchOpt.isEmpty()) {
            ReferenceCountUtil.release(request);
            ctx.channel().attr(RequestAttributes.ROUTE_ID).set("unmatched");
            ErrorResponses.sendAndClose(
                    ctx.channel(),
                    HttpResponseStatus.NOT_FOUND,
                    "route_not_found",
                    "No route matched host and path",
                    requestId
            );
            return;
        }

        RouteMatch match = matchOpt.get();
        ctx.channel().attr(RequestAttributes.ROUTE_ID).set(match.route().id());

        LoadBalancerContext lbCtx = new LoadBalancerContext(
                request.headers().get("X-Hash-Key"),
                clientIp,
                request.uri()
        );
        Optional<TargetStats> chosenOpt = match.upstreamCluster().choose(lbCtx);

        if (chosenOpt.isEmpty()) {
            ReferenceCountUtil.release(request);
            ErrorResponses.sendAndClose(
                    ctx.channel(),
                    HttpResponseStatus.SERVICE_UNAVAILABLE,
                    "no_upstream_targets",
                    "Upstream cluster has no available targets",
                    requestId
            );
            return;
        }

        TargetStats targetStats = chosenOpt.get();
        UpstreamTarget target = targetStats.target();
        InetSocketAddress upstreamAddress = new InetSocketAddress(target.host(), target.port());
        ctx.channel().attr(RequestAttributes.UPSTREAM_ADDR).set(target.host() + ":" + target.port());
        request.setUri(match.rewrittenUri());

        targetStats.onRequestStart();
        Future<PooledConnection> acquireFuture = connectionPool.acquire(ctx.channel().eventLoop(), upstreamAddress);

        acquireFuture.addListener((Future<PooledConnection> future) -> {
            if (!future.isSuccess()) {
                targetStats.onRequestFailure();
                ReferenceCountUtil.release(request);
                Throwable cause = future.cause();

                HttpResponseStatus status;
                String code;
                if (cause instanceof PoolExhaustedException) {
                    status = HttpResponseStatus.SERVICE_UNAVAILABLE;
                    code = "upstream_pool_exhausted";
                } else if (cause instanceof ConnectTimeoutException) {
                    status = HttpResponseStatus.GATEWAY_TIMEOUT;
                    code = "upstream_connect_timeout";
                } else {
                    status = HttpResponseStatus.BAD_GATEWAY;
                    code = "upstream_connect_failed";
                }

                log.warn("Failed to acquire upstream connection to {} [requestId={}]: {}",
                        upstreamAddress, requestId, cause != null ? cause.getMessage() : "unknown");
                ErrorResponses.sendAndClose(ctx.channel(), status, code, "Unable to reach upstream server", requestId);
                return;
            }

            PooledConnection conn = future.getNow();
            this.activeConnection = conn;

            if (!ctx.channel().isActive()) {
                targetStats.onRequestSuccess();
                ReferenceCountUtil.release(request);
                conn.release(true);
                return;
            }

            conn.backendHandler().attachRequest(conn, targetStats, ctx.channel(), requestId, keepClientAlive);

            conn.channel().writeAndFlush(request).addListener((ChannelFuture writeFuture) -> {
                if (!writeFuture.isSuccess()) {
                    log.warn("Failed writing request to upstream [requestId={}]", requestId, writeFuture.cause());
                    targetStats.onRequestFailure();
                    conn.backendHandler().detachRequest();
                    conn.release(false);
                }
            });
        });
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (activeConnection != null && activeConnection.isLeased()) {
            activeConnection.release(false);
            activeConnection = null;
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof TooLongFrameException) {
            ErrorResponses.sendAndClose(
                    ctx.channel(),
                    HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE,
                    "payload_too_large",
                    "Request payload exceeds configured maximum size",
                    null
            );
            return;
        }
        log.error("Frontend channel error", cause);
        ctx.close();
    }

    private static String extractClientIp(SocketAddress remoteAddress) {
        if (remoteAddress instanceof InetSocketAddress inet && inet.getAddress() != null) {
            return inet.getAddress().getHostAddress();
        }
        return "";
    }
}
