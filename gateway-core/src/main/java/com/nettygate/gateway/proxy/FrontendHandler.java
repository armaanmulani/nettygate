package com.nettygate.gateway.proxy;

import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import com.nettygate.gateway.lb.LoadBalancerContext;
import com.nettygate.gateway.lb.TargetStats;
import com.nettygate.gateway.lb.UpstreamCluster;
import com.nettygate.gateway.metrics.MetricsRegistry;
import com.nettygate.gateway.pool.PoolExhaustedException;
import com.nettygate.gateway.pool.PooledConnection;
import com.nettygate.gateway.pool.UpstreamConnectionPool;
import com.nettygate.gateway.ratelimit.RateLimitDecision;
import com.nettygate.gateway.ratelimit.RateLimitManager;
import com.nettygate.gateway.resilience.CircuitBreaker;
import com.nettygate.gateway.resilience.RetryPolicy;
import com.nettygate.gateway.resilience.UpstreamAttemptListener;
import com.nettygate.gateway.routing.ConfigHolder;
import com.nettygate.gateway.routing.RouteMatch;
import com.nettygate.gateway.routing.RouteTable;
import com.nettygate.gateway.security.AuthManager;
import com.nettygate.gateway.security.AuthResult;
import com.nettygate.gateway.util.RequestAttributes;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.*;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ScheduledFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class FrontendHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final Logger log = LoggerFactory.getLogger(FrontendHandler.class);

    private final UpstreamConnectionPool connectionPool;
    private final ConfigHolder configHolder;
    private final ResilienceConfig resilienceConfig;
    private final AuthManager authManager;
    private final RateLimitManager rateLimitManager;
    private final MetricsRegistry metricsRegistry;
    private RequestExecution activeExecution;

    public FrontendHandler(
            UpstreamConnectionPool connectionPool,
            ConfigHolder configHolder,
            ResilienceConfig resilienceConfig,
            AuthManager authManager,
            RateLimitManager rateLimitManager,
            MetricsRegistry metricsRegistry
    ) {
        super(false);
        this.connectionPool = connectionPool;
        this.configHolder = configHolder;
        this.resilienceConfig = resilienceConfig != null ? resilienceConfig : ResilienceConfig.defaults();
        this.authManager = authManager;
        this.rateLimitManager = rateLimitManager;
        this.metricsRegistry = metricsRegistry;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        if (request.decoderResult().isFailure()) {
            ReferenceCountUtil.release(request);
            ErrorResponses.sendAndClose(ctx.channel(), HttpResponseStatus.BAD_REQUEST, "bad_request", "Malformed HTTP request", null);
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
            ErrorResponses.sendAndClose(ctx.channel(), HttpResponseStatus.NOT_FOUND, "route_not_found", "No route matched host and path", requestId);
            return;
        }

        RouteMatch match = matchOpt.get();
        String routeId = match.route().id();
        ctx.channel().attr(RequestAttributes.ROUTE_ID).set(routeId);
        request.setUri(match.rewrittenUri());

        // 1. Authenticate & authorize BEFORE rate limiting (prevents unauthenticated floods from draining quotas)
        if (authManager != null) {
            AuthResult authResult = authManager.authenticate(match.route(), request);
            if (!authResult.authenticated()) {
                ReferenceCountUtil.release(request);
                if (authResult.forbidden()) {
                    if (metricsRegistry != null) metricsRegistry.recordAuth(routeId, "forbidden");
                    ErrorResponses.sendAndClose(ctx.channel(), HttpResponseStatus.FORBIDDEN, authResult.errorCode(), authResult.errorMessage(), requestId);
                } else {
                    if (metricsRegistry != null) metricsRegistry.recordAuth(routeId, "unauthorized");
                    ErrorResponses.sendAndClose(ctx.channel(), HttpResponseStatus.UNAUTHORIZED, authResult.errorCode(), authResult.errorMessage(), requestId);
                }
                return;
            }
            if (match.route().auth() != null && !"NONE".equalsIgnoreCase(match.route().auth().mode()) && metricsRegistry != null) {
                metricsRegistry.recordAuth(routeId, "allowed");
            }
        }

        // 2. Evaluate rate limit (synchronous fast path when unthrottled)
        if (match.route().rateLimit() == null || rateLimitManager == null) {
            startExecution(ctx, request, match, clientIp, requestId, keepClientAlive, null);
            return;
        }

        ctx.channel().config().setAutoRead(false);
        rateLimitManager.evaluate(match.route(), request, clientIp)
                .whenCompleteAsync((decision, err) -> {
                    if (ctx.channel().isActive()) {
                        ctx.channel().config().setAutoRead(true);
                    }
                    if (!ctx.channel().isActive()) {
                        ReferenceCountUtil.release(request);
                        return;
                    }
                    if (err != null || decision == null) {
                        if (metricsRegistry != null) metricsRegistry.recordRateLimit(routeId, "fail_open");
                        startExecution(ctx, request, match, clientIp, requestId, keepClientAlive, null);
                        return;
                    }
                    if (!decision.allowed()) {
                        ReferenceCountUtil.release(request);
                        if (metricsRegistry != null) metricsRegistry.recordRateLimit(routeId, "rejected");
                        sendTooManyRequests(ctx.channel(), decision, requestId, keepClientAlive);
                        return;
                    }
                    if (metricsRegistry != null) {
                        metricsRegistry.recordRateLimit(routeId, decision.failOpenTriggered() ? "fail_open" : "allowed");
                    }
                    startExecution(ctx, request, match, clientIp, requestId, keepClientAlive, decision);
                }, ctx.channel().eventLoop());
    }

    private void startExecution(ChannelHandlerContext ctx, FullHttpRequest request, RouteMatch match,
                                String clientIp, String requestId, boolean keepClientAlive, RateLimitDecision rlDecision) {
        RequestExecution execution = new RequestExecution(ctx, request, match, clientIp, requestId, keepClientAlive, rlDecision);
        this.activeExecution = execution;
        execution.start();
    }

    private static void sendTooManyRequests(Channel channel, RateLimitDecision decision, String requestId, boolean keepAlive) {
        String json = "{\"error\":\"rate_limit_exceeded\",\"message\":\"Too many requests\",\"requestId\":\"" + requestId + "\"}";
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        DefaultFullHttpResponse resp = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.TOO_MANY_REQUESTS, buf);
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        resp.headers().set("X-Request-Id", requestId);
        resp.headers().setInt("X-RateLimit-Limit", decision.limit());
        resp.headers().setInt("X-RateLimit-Remaining", 0);
        resp.headers().set(HttpHeaderNames.RETRY_AFTER, String.valueOf(decision.retryAfterSeconds()));
        HttpUtil.setKeepAlive(resp, keepAlive);
        ChannelFuture future = channel.writeAndFlush(resp);
        if (!keepAlive) future.addListener(ChannelFutureListener.CLOSE);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (activeExecution != null) {
            activeExecution.cancelOnClientDisconnect();
            activeExecution = null;
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof TooLongFrameException) {
            ErrorResponses.sendAndClose(ctx.channel(), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE, "payload_too_large", "Request payload exceeds configured maximum size", null);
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

    private final class RequestExecution {
        private final ChannelHandlerContext ctx;
        private final FullHttpRequest originalRequest;
        private final RouteMatch match;
        private final UpstreamCluster cluster;
        private final String clientIp;
        private final String requestId;
        private final boolean keepClientAlive;
        private final RateLimitDecision rateLimitDecision;
        private final Set<String> triedTargetIds = new HashSet<>();

        private ScheduledFuture<?> timeoutFuture;
        private PooledConnection currentConn;
        private int attempt = 0;
        private boolean completed = false;

        RequestExecution(ChannelHandlerContext ctx, FullHttpRequest originalRequest, RouteMatch match,
                         String clientIp, String requestId, boolean keepClientAlive, RateLimitDecision rateLimitDecision) {
            this.ctx = ctx;
            this.originalRequest = originalRequest;
            this.match = match;
            this.cluster = match.upstreamCluster();
            this.clientIp = clientIp;
            this.requestId = requestId;
            this.keepClientAlive = keepClientAlive;
            this.rateLimitDecision = rateLimitDecision;
        }

        void start() {
            cluster.retryBudget().onRequest();
            long timeoutMs = match.route().timeoutMs() > 0 ? match.route().timeoutMs() : resilienceConfig.defaultTimeoutMs();
            timeoutFuture = ctx.channel().eventLoop().schedule(this::onOverallTimeout, timeoutMs, TimeUnit.MILLISECONDS);
            executeAttempt();
        }

        private void executeAttempt() {
            if (completed || !ctx.channel().isActive()) {
                finish(null);
                return;
            }
            attempt++;
            CircuitBreaker cb = cluster.circuitBreaker();
            if (!cb.tryAcquirePermission()) {
                if (metricsRegistry != null) metricsRegistry.recordCircuitBreakerRejection(cluster.name());
                failClient(HttpResponseStatus.SERVICE_UNAVAILABLE, "circuit_breaker_open", "Upstream circuit breaker is open");
                return;
            }

            LoadBalancerContext lbCtx = new LoadBalancerContext(originalRequest.headers().get("X-Hash-Key"), clientIp, originalRequest.uri());
            Optional<TargetStats> chosenOpt = cluster.chooseExcluding(lbCtx, triedTargetIds);
            if (chosenOpt.isEmpty()) {
                cb.onFailure();
                failClient(HttpResponseStatus.SERVICE_UNAVAILABLE, "no_upstream_targets", "Upstream cluster has no available targets");
                return;
            }

            TargetStats targetStats = chosenOpt.get();
            UpstreamTarget target = targetStats.target();
            triedTargetIds.add(target.id());

            InetSocketAddress upstreamAddr = new InetSocketAddress(target.host(), target.port());
            ctx.channel().attr(RequestAttributes.UPSTREAM_ADDR).set(target.host() + ":" + target.port());

            targetStats.onRequestStart();
            Future<PooledConnection> acquireFuture = connectionPool.acquire(ctx.channel().eventLoop(), upstreamAddr);

            acquireFuture.addListener((Future<PooledConnection> future) -> {
                if (completed) {
                    if (future.isSuccess()) {
                        targetStats.onRequestSuccess();
                        future.getNow().release(true);
                    } else {
                        targetStats.onRequestFailure();
                    }
                    return;
                }

                if (!future.isSuccess()) {
                    targetStats.onRequestFailure();
                    cb.onFailure();
                    Throwable cause = future.cause();
                    if (canRetry()) {
                        scheduleRetry();
                        return;
                    }
                    if (cause instanceof PoolExhaustedException) {
                        failClient(HttpResponseStatus.SERVICE_UNAVAILABLE, "upstream_pool_exhausted", "Unable to reach upstream server");
                    } else if (cause instanceof ConnectTimeoutException) {
                        failClient(HttpResponseStatus.GATEWAY_TIMEOUT, "upstream_connect_timeout", "Unable to reach upstream server");
                    } else {
                        failClient(HttpResponseStatus.BAD_GATEWAY, "upstream_connect_failed", "Unable to reach upstream server");
                    }
                    return;
                }

                PooledConnection conn = future.getNow();
                this.currentConn = conn;
                if (!ctx.channel().isActive()) {
                    targetStats.onRequestSuccess();
                    conn.release(true);
                    finish(null);
                    return;
                }

                UpstreamAttemptListener attemptListener = new UpstreamAttemptListener() {
                    @Override
                    public void onUpstreamResponse(FullHttpResponse response, boolean upstreamKeepAlive) {
                        currentConn = null;
                        if (completed) {
                            response.release();
                            return;
                        }
                        int code = response.status().code();
                        if (code >= 500) {
                            cb.onFailure();
                            if (RetryPolicy.isRetryableStatus(code) && canRetry()) {
                                response.release();
                                scheduleRetry();
                                return;
                            }
                        } else {
                            cb.onSuccess();
                        }
                        finish(response);
                    }

                    @Override
                    public void onUpstreamFailure(String errorCode, String errorMessage) {
                        currentConn = null;
                        if (completed) return;
                        cb.onFailure();
                        if (canRetry()) {
                            scheduleRetry();
                            return;
                        }
                        failClient(HttpResponseStatus.BAD_GATEWAY, errorCode, errorMessage);
                    }
                };

                conn.backendHandler().attachRequest(conn, targetStats, attemptListener, requestId);
                FullHttpRequest attemptReq = originalRequest.retainedDuplicate();
                conn.channel().writeAndFlush(attemptReq).addListener((ChannelFuture writeFuture) -> {
                    if (!writeFuture.isSuccess()) {
                        log.warn("Failed writing request to upstream [requestId={}, attempt={}]", requestId, attempt, writeFuture.cause());
                        targetStats.onRequestFailure();
                        cb.onFailure();
                        conn.backendHandler().detachRequest();
                        conn.release(false);
                        currentConn = null;
                        if (!completed) {
                            if (canRetry()) scheduleRetry();
                            else failClient(HttpResponseStatus.BAD_GATEWAY, "upstream_write_failed", "Failed writing request to upstream");
                        }
                    }
                });
            });
        }

        private boolean canRetry() {
            return attempt <= resilienceConfig.maxRetries()
                    && RetryPolicy.isIdempotent(originalRequest.method())
                    && cluster.retryBudget().tryConsumeRetry();
        }

        private void scheduleRetry() {
            if (metricsRegistry != null) metricsRegistry.recordRetry(match.route().id());
            long backoffMs = RetryPolicy.computeJitteredBackoffMs(attempt, resilienceConfig.baseBackoffMs(), resilienceConfig.maxBackoffMs());
            ctx.channel().eventLoop().schedule(this::executeAttempt, backoffMs, TimeUnit.MILLISECONDS);
        }

        private void onOverallTimeout() {
            if (completed) return;
            if (metricsRegistry != null) metricsRegistry.recordTimeout(match.route().id());
            cluster.circuitBreaker().onFailure();
            if (currentConn != null && currentConn.isLeased()) {
                currentConn.backendHandler().detachRequest();
                currentConn.release(false);
                currentConn = null;
            }
            failClient(HttpResponseStatus.GATEWAY_TIMEOUT, "upstream_request_timeout", "Upstream request exceeded route timeout");
        }

        private void failClient(HttpResponseStatus status, String code, String message) {
            if (completed) return;
            completed = true;
            cancelTimeout();
            ReferenceCountUtil.release(originalRequest);
            if (ctx.channel().isActive()) ErrorResponses.sendAndClose(ctx.channel(), status, code, message, requestId);
        }

        private void finish(FullHttpResponse response) {
            if (completed) {
                if (response != null) response.release();
                return;
            }
            completed = true;
            cancelTimeout();
            ReferenceCountUtil.release(originalRequest);
            if (response == null) return;
            if (!ctx.channel().isActive()) {
                response.release();
                return;
            }
            HttpHeaderRewriter.rewriteResponse(response, requestId, keepClientAlive);
            if (rateLimitDecision != null) {
                response.headers().setInt("X-RateLimit-Limit", rateLimitDecision.limit());
                response.headers().setInt("X-RateLimit-Remaining", rateLimitDecision.remaining());
            }
            ChannelFuture writeFuture = ctx.channel().writeAndFlush(response);
            if (!keepClientAlive) writeFuture.addListener(ChannelFutureListener.CLOSE);
        }

        void cancelOnClientDisconnect() {
            if (completed) return;
            completed = true;
            cancelTimeout();
            ReferenceCountUtil.release(originalRequest);
            if (currentConn != null && currentConn.isLeased()) {
                currentConn.backendHandler().detachRequest();
                currentConn.release(false);
                currentConn = null;
            }
        }

        private void cancelTimeout() {
            if (timeoutFuture != null) {
                timeoutFuture.cancel(false);
                timeoutFuture = null;
            }
        }
    }
}
