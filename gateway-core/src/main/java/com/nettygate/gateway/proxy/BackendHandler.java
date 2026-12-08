package com.nettygate.gateway.proxy;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BackendHandler extends SimpleChannelInboundHandler<FullHttpResponse> {

    private static final Logger log = LoggerFactory.getLogger(BackendHandler.class);

    private final Channel clientChannel;
    private final String requestId;
    private final boolean keepClientAlive;
    private boolean responseRelayed = false;

    public BackendHandler(Channel clientChannel, String requestId, boolean keepClientAlive) {
        // autoRelease = false because we explicitly forward the retained FullHttpResponse to clientChannel
        super(false);
        this.clientChannel = clientChannel;
        this.requestId = requestId;
        this.keepClientAlive = keepClientAlive;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse response) {
        responseRelayed = true;

        if (!clientChannel.isActive()) {
            response.release();
            ctx.close();
            return;
        }

        HttpHeaderRewriter.rewriteResponse(response, requestId, keepClientAlive);

        var writeFuture = clientChannel.writeAndFlush(response);
        if (!keepClientAlive) {
            writeFuture.addListener(ChannelFutureListener.CLOSE);
        }

        // Phase 2 closes upstream connection after response (pooling added in Phase 5)
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (!responseRelayed && clientChannel.isActive()) {
            log.warn("Upstream closed prematurely before sending response [requestId={}]", requestId);
            ErrorResponses.sendAndClose(
                    clientChannel,
                    HttpResponseStatus.BAD_GATEWAY,
                    "upstream_premature_close",
                    "Upstream closed connection before sending a response",
                    requestId
            );
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Upstream handler exception [requestId={}]", requestId, cause);
        ctx.close();
        if (!responseRelayed && clientChannel.isActive()) {
            ErrorResponses.sendAndClose(
                    clientChannel,
                    HttpResponseStatus.BAD_GATEWAY,
                    "upstream_error",
                    "Upstream communication failure",
                    requestId
            );
        }
    }
}