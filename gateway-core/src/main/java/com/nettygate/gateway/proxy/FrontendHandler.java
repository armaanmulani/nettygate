package com.nettygate.gateway.proxy;

import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.routing.ConfigHolder;
import com.nettygate.gateway.routing.RouteMatch;
import com.nettygate.gateway.routing.RouteTable;
import com.nettygate.gateway.util.RequestAttributes;
import io.netty.channel.*;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.*;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.List;
import java.util.Optional;

public class FrontendHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final Logger log = LoggerFactory.getLogger(FrontendHandler.class);

    private final UpstreamConnector upstreamConnector;
    private final ConfigHolder configHolder;
    private Channel activeUpstreamChannel;

    public FrontendHandler(UpstreamConnector upstreamConnector, ConfigHolder configHolder) {
        super(false);
        this.upstreamConnector = upstreamConnector;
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

        // 1. Pin immutable RouteTable snapshot once for the entire request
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

        List<UpstreamTarget> targets = match.upstreamGroup().targets();
        if (targets.isEmpty()) {
            ReferenceCountUtil.release(request);
            ErrorResponses.sendAndClose(
                    ctx.channel(),
                    HttpResponseStatus.SERVICE_UNAVAILABLE,
                    "no_upstream_targets",
                    "Upstream group has no configured targets",
                    requestId
            );
            return;
        }

        // Phase 4 selects first target; Phase 6 introduces full load-balancing strategies
        UpstreamTarget target = targets.getFirst();
        InetSocketAddress upstreamAddress = new InetSocketAddress(target.host(), target.port());
        ctx.channel().attr(RequestAttributes.UPSTREAM_ADDR).set(target.host() + ":" + target.port());

        // Apply rewritten URI (e.g. stripPrefix)
        request.setUri(match.rewrittenUri());

        BackendHandler backendHandler = new BackendHandler(ctx.channel(), requestId, keepClientAlive);
        ChannelFuture connectFuture = upstreamConnector.connect(ctx.channel().eventLoop(), upstreamAddress, backendHandler);

        connectFuture.addListener((ChannelFuture future) -> {
            if (!future.isSuccess()) {
                ReferenceCountUtil.release(request);
                Throwable cause = future.cause();
                HttpResponseStatus status = (cause instanceof ConnectTimeoutException)
                        ? HttpResponseStatus.GATEWAY_TIMEOUT
                        : HttpResponseStatus.BAD_GATEWAY;
                String code = (status == HttpResponseStatus.GATEWAY_TIMEOUT)
                        ? "upstream_connect_timeout"
                        : "upstream_connect_failed";

                log.warn("Failed to connect to upstream {} [requestId={}]: {}",
                        upstreamAddress, requestId, cause != null ? cause.getMessage() : "unknown");
                ErrorResponses.sendAndClose(ctx.channel(), status, code, "Unable to reach upstream server", requestId);
                return;
            }

            Channel upstreamChannel = future.channel();
            this.activeUpstreamChannel = upstreamChannel;

            if (!ctx.channel().isActive()) {
                ReferenceCountUtil.release(request);
                upstreamChannel.close();
                return;
            }

            upstreamChannel.writeAndFlush(request).addListener((ChannelFuture writeFuture) -> {
                if (!writeFuture.isSuccess()) {
                    log.warn("Failed writing request to upstream [requestId={}]", requestId, writeFuture.cause());
                    upstreamChannel.close();
                }
            });
        });
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (activeUpstreamChannel != null && activeUpstreamChannel.isActive()) {
            activeUpstreamChannel.close();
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