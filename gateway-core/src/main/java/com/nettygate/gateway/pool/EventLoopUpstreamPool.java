package com.nettygate.gateway.pool;

import com.nettygate.gateway.config.GatewayConfig.PoolConfig;
import com.nettygate.gateway.metrics.MetricsRegistry;
import com.nettygate.gateway.proxy.BackendHandler;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.*;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollSocketChannel;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.ScheduledFuture;

import java.net.InetSocketAddress;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;

/**
 * Single-threaded connection pool partition owned exclusively by one Netty EventLoop.
 * Zero locks or atomic contention on the hot path.
 */
public final class EventLoopUpstreamPool {

    private record PendingAcquire(Promise<PooledConnection> promise, ScheduledFuture<?> timeoutTask) {}

    private final EventLoop eventLoop;
    private final InetSocketAddress targetAddress;
    private final PoolConfig poolConfig;
    private final int connectTimeoutMs;
    private final int maxResponseBytes;
    private final MetricsRegistry metrics;
    private final long maxIdleNanos;

    private final Deque<PooledConnection> idleConnections = new ArrayDeque<>();
    private final Deque<PendingAcquire> pendingWaiters = new ArrayDeque<>();
    private int totalConnections = 0;
    private boolean closed = false;

    public EventLoopUpstreamPool(
            EventLoop eventLoop,
            InetSocketAddress targetAddress,
            PoolConfig poolConfig,
            int connectTimeoutMs,
            int maxResponseBytes,
            MetricsRegistry metrics
    ) {
        this.eventLoop = eventLoop;
        this.targetAddress = targetAddress;
        this.poolConfig = poolConfig;
        this.connectTimeoutMs = connectTimeoutMs;
        this.maxResponseBytes = maxResponseBytes;
        this.metrics = metrics;
        this.maxIdleNanos = TimeUnit.MILLISECONDS.toNanos(poolConfig.maxIdleMs());
    }

    public Future<PooledConnection> acquire() {
        assert eventLoop.inEventLoop() : "Must be called on owning EventLoop";

        Promise<PooledConnection> promise = eventLoop.newPromise();
        if (closed) {
            promise.setFailure(new IllegalStateException("Upstream connection pool is closed"));
            return promise;
        }

        // 1. Try reusing an existing healthy idle connection (LIFO for warm TCP window)
        PooledConnection idle = pollValidIdleConnection();
        if (idle != null) {
            idle.markLeased();
            metrics.recordPoolHit();
            promise.setSuccess(idle);
            return promise;
        }

        // 2. Open a new connection if under the per-EventLoop cap
        if (totalConnections < poolConfig.maxConnectionsPerEventLoop()) {
            metrics.recordPoolMiss();
            dialNewConnection(promise);
            return promise;
        }

        // 3. Enqueue waiter if queue capacity remains
        if (pendingWaiters.size() >= poolConfig.maxPendingAcquires()) {
            metrics.recordPoolRejected();
            promise.setFailure(new PoolExhaustedException(
                    "Connection pool exhausted for " + targetAddress + " (active=" + totalConnections + ")"
            ));
            return promise;
        }

        ScheduledFuture<?> timeoutTask = eventLoop.schedule(() -> {
            pendingWaiters.removeIf(w -> w.promise() == promise);
            if (!promise.isDone()) {
                metrics.recordPoolRejected();
                promise.setFailure(new PoolExhaustedException(
                        "Timed out waiting for pooled connection to " + targetAddress
                ));
            }
        }, poolConfig.acquireTimeoutMs(), TimeUnit.MILLISECONDS);

        pendingWaiters.offerLast(new PendingAcquire(promise, timeoutTask));
        return promise;
    }

    void release(PooledConnection conn, boolean reusable) {
        assert eventLoop.inEventLoop() : "Must be called on owning EventLoop";

        conn.backendHandler().detachRequest();

        if (closed || !reusable || !conn.channel().isActive()) {
            conn.channel().close();
            // Note: closeFuture listener handles decrementing totalConnections & serving pending waiters
            return;
        }

        // Hand directly to next queued waiter if one is waiting
        while (!pendingWaiters.isEmpty()) {
            PendingAcquire waiter = pendingWaiters.pollFirst();
            waiter.timeoutTask().cancel(false);
            if (!waiter.promise().isDone()) {
                conn.markLeased();
                metrics.recordPoolHit();
                waiter.promise().setSuccess(conn);
                return;
            }
        }

        idleConnections.offerLast(conn);
    }

    private PooledConnection pollValidIdleConnection() {
        long now = System.nanoTime();
        while (!idleConnections.isEmpty()) {
            PooledConnection candidate = idleConnections.pollLast();
            Channel ch = candidate.channel();
            if (!ch.isActive() || !ch.isOpen() || !ch.isWritable()) {
                ch.close();
                continue;
            }
            if ((now - candidate.lastUsedNanos()) > maxIdleNanos) {
                ch.close();
                continue;
            }
            return candidate;
        }
        return null;
    }

    private void dialNewConnection(Promise<PooledConnection> promise) {
        totalConnections++;
        BackendHandler backendHandler = new BackendHandler();

        Class<? extends SocketChannel> channelClass = (eventLoop.parent() instanceof EpollEventLoopGroup)
                ? EpollSocketChannel.class
                : NioSocketChannel.class;

        Bootstrap bootstrap = new Bootstrap()
                .group(eventLoop)
                .channel(channelClass)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(32 * 1024, 64 * 1024))
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast("httpCodec", new HttpClientCodec());
                        p.addLast("aggregator", new HttpObjectAggregator(maxResponseBytes));
                        p.addLast("backendHandler", backendHandler);
                    }
                });

        bootstrap.connect(targetAddress).addListener((ChannelFuture future) -> {
            if (!future.isSuccess()) {
                totalConnections--;
                promise.tryFailure(future.cause());
                drainNextWaiterIfCapacity();
                return;
            }

            Channel ch = future.channel();
            PooledConnection conn = new PooledConnection(ch, targetAddress, this, backendHandler);

            // Track unexpected server-side closes while idle or active
            ch.closeFuture().addListener(cf -> {
                idleConnections.remove(conn);
                totalConnections--;
                drainNextWaiterIfCapacity();
            });

            if (!promise.trySuccess(conn)) {
                // Caller cancelled/timed out while connect was in flight
                conn.release(true);
            }
        });
    }

    private void drainNextWaiterIfCapacity() {
        if (closed) {
            return;
        }
        while (!pendingWaiters.isEmpty() && totalConnections < poolConfig.maxConnectionsPerEventLoop()) {
            PendingAcquire waiter = pendingWaiters.pollFirst();
            waiter.timeoutTask().cancel(false);
            if (!waiter.promise().isDone()) {
                metrics.recordPoolMiss();
                dialNewConnection(waiter.promise());
                return;
            }
        }
    }

    public int idleCount() {
        return idleConnections.size();
    }

    public int totalCount() {
        return totalConnections;
    }

    public void close() {
        closed = true;
        while (!pendingWaiters.isEmpty()) {
            PendingAcquire waiter = pendingWaiters.pollFirst();
            waiter.timeoutTask().cancel(false);
            waiter.promise().tryFailure(new IllegalStateException("Pool shutting down"));
        }
        while (!idleConnections.isEmpty()) {
            idleConnections.pollFirst().channel().close();
        }
    }
}