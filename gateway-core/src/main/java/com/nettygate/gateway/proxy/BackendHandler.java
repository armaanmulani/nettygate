package com.nettygate.gateway.proxy;

import com.nettygate.gateway.lb.TargetStats;
import com.nettygate.gateway.pool.PooledConnection;
import com.nettygate.gateway.resilience.UpstreamAttemptListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BackendHandler extends SimpleChannelInboundHandler<FullHttpResponse> {

    private static final Logger log = LoggerFactory.getLogger(BackendHandler.class);

    private PooledConnection pooledConnection;
    private TargetStats targetStats;
    private UpstreamAttemptListener listener;
    private String requestId;
    private boolean statsRecorded;

    public BackendHandler() {
        super(false);
    }

    public void attachRequest(
            PooledConnection conn,
            TargetStats targetStats,
            UpstreamAttemptListener listener,
            String requestId
    ) {
        this.pooledConnection = conn;
        this.targetStats = targetStats;
        this.listener = listener;
        this.requestId = requestId;
        this.statsRecorded = false;
    }

    public void detachRequest() {
        this.pooledConnection = null;
        this.targetStats = null;
        this.listener = null;
        this.requestId = null;
        this.statsRecorded = false;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse response) {
        PooledConnection conn = this.pooledConnection;
        TargetStats stats = this.targetStats;
        UpstreamAttemptListener activeListener = this.listener;

        if (conn == null || activeListener == null) {
            response.release();
            ctx.close();
            return;
        }

        int statusCode = response.status().code();
        recordOutcome(stats, statusCode < 500);

        boolean upstreamKeepAlive = HttpUtil.isKeepAlive(response);
        conn.release(upstreamKeepAlive);

        activeListener.onUpstreamResponse(response, upstreamKeepAlive);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        PooledConnection conn = this.pooledConnection;
        TargetStats stats = this.targetStats;
        UpstreamAttemptListener activeListener = this.listener;
        String reqId = this.requestId;

        recordOutcome(stats, false);

        if (conn != null) {
            conn.release(false);
        }

        if (activeListener != null) {
            log.warn("Upstream closed prematurely before sending response [requestId={}]", reqId);
            activeListener.onUpstreamFailure(
                    "upstream_premature_close",
                    "Upstream closed connection before sending a response"
            );
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        PooledConnection conn = this.pooledConnection;
        TargetStats stats = this.targetStats;
        UpstreamAttemptListener activeListener = this.listener;
        String reqId = this.requestId;

        recordOutcome(stats, false);

        log.error("Upstream handler exception [requestId={}]", reqId, cause);
        if (conn != null) {
            conn.release(false);
        } else {
            ctx.close();
        }

        if (activeListener != null) {
            activeListener.onUpstreamFailure(
                    "upstream_error",
                    "Upstream communication failure"
            );
        }
    }

    private void recordOutcome(TargetStats stats, boolean success) {
        if (stats != null && !statsRecorded) {
            statsRecorded = true;
            if (success) {
                stats.onRequestSuccess();
            } else {
                stats.onRequestFailure();
            }
        }
    }
}
