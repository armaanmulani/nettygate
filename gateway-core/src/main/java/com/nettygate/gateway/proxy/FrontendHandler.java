package com.nettygate.gateway.proxy;

import com.nettygate.gateway.util.RequestAttributes;
import io.netty.channel.*;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.*;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

public class FrontendHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final Logger log = LoggerFactory.getLogger(FrontendHandler.class);

    private final UpstreamConnector upstreamConnector;
    private final InetSocketAddress upstreamAddress;
    private Channel activeUpstreamChannel;

    public FrontendHandler(UpstreamConnector upstreamConnector, InetSocketAddress upstreamAddress) {
        // autoRelease = false so we can safely forward the retained request to the upstream channel
        super(false);
        this.upstreamConnector = upstreamConnector;
        this.upstreamAddress = upstreamAddress;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        // 1. Validate HTTP decoder result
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
        ctx.channel().attr(RequestAttributes.UPSTREAM_ADDR).set(upstreamAddress.getHostString() + ":" + upstreamAddress.getPort());

        // 2. Dial upstream on the same EventLoop thread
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

            // Client disconnected while upstream connect was in flight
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