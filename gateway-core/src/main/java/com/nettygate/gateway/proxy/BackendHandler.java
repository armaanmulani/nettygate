package com.nettygate.gateway.proxy;

import com.nettygate.gateway.pool.PooledConnection;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BackendHandler extends SimpleChannelInboundHandler<FullHttpResponse> {

    private static final Logger log = LoggerFactory.getLogger(BackendHandler.class);

    private PooledConnection pooledConnection;
    private Channel clientChannel;
    private String requestId;
    private boolean keepClientAlive;
    private boolean responseRelayed;

    public BackendHandler() {
        super(false);
    }

    public void attachRequest(PooledConnection conn, Channel clientChannel, String requestId, boolean keepClientAlive) {
        this.pooledConnection = conn;
        this.clientChannel = clientChannel;
        this.requestId = requestId;
        this.keepClientAlive = keepClientAlive;
        this.responseRelayed = false;
    }

    public void detachRequest() {
        this.pooledConnection = null;
        this.clientChannel = null;
        this.requestId = null;
        this.keepClientAlive = false;
        this.responseRelayed = false;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse response) {
        PooledConnection conn = this.pooledConnection;
        Channel client = this.clientChannel;
        String reqId = this.requestId;
        boolean keepClient = this.keepClientAlive;

        if (conn == null || client == null) {
            // Unsolicited data on an idle pooled socket -> poison and close it
            response.release();
            ctx.close();
            return;
        }

        this.responseRelayed = true;
        boolean upstreamKeepAlive = HttpUtil.isKeepAlive(response);

        if (!client.isActive()) {
            response.release();
            // Response was fully read cleanly, so socket can still be reused if upstream allows keep-alive
            conn.release(upstreamKeepAlive);
            return;
        }

        HttpHeaderRewriter.rewriteResponse(response, reqId, keepClient);

        var writeFuture = client.writeAndFlush(response);
        if (!keepClient) {
            writeFuture.addListener(ChannelFutureListener.CLOSE);
        }

        // Return healthy connection back to the EventLoop pool!
        conn.release(upstreamKeepAlive);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        PooledConnection conn = this.pooledConnection;
        Channel client = this.clientChannel;
        String reqId = this.requestId;
        boolean relayed = this.responseRelayed;

        if (conn != null) {
            conn.release(false);
        }

        if (!relayed && client != null && client.isActive()) {
            log.warn("Upstream closed prematurely before sending response [requestId={}]", reqId);
            ErrorResponses.sendAndClose(
                    client,
                    HttpResponseStatus.BAD_GATEWAY,
                    "upstream_premature_close",
                    "Upstream closed connection before sending a response",
                    reqId
            );
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        PooledConnection conn = this.pooledConnection;
        Channel client = this.clientChannel;
        String reqId = this.requestId;
        boolean relayed = this.responseRelayed;

        log.error("Upstream handler exception [requestId={}]", reqId, cause);
        if (conn != null) {
            conn.release(false);
        } else {
            ctx.close();
        }

        if (!relayed && client != null && client.isActive()) {
            ErrorResponses.sendAndClose(
                    client,
                    HttpResponseStatus.BAD_GATEWAY,
                    "upstream_error",
                    "Upstream communication failure",
                    reqId
            );
        }
    }
}