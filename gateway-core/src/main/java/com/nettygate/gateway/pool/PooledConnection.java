package com.nettygate.gateway.pool;

import com.nettygate.gateway.proxy.BackendHandler;
import io.netty.channel.Channel;

import java.net.InetSocketAddress;

public final class PooledConnection {

    private final Channel channel;
    private final InetSocketAddress targetAddress;
    private final EventLoopUpstreamPool ownerPool;
    private final BackendHandler backendHandler;
    private long lastUsedNanos;
    private boolean leased;

    public PooledConnection(
            Channel channel,
            InetSocketAddress targetAddress,
            EventLoopUpstreamPool ownerPool,
            BackendHandler backendHandler
    ) {
        this.channel = channel;
        this.targetAddress = targetAddress;
        this.ownerPool = ownerPool;
        this.backendHandler = backendHandler;
        this.lastUsedNanos = System.nanoTime();
        this.leased = true;
    }

    public Channel channel() {
        return channel;
    }

    public InetSocketAddress targetAddress() {
        return targetAddress;
    }

    public BackendHandler backendHandler() {
        return backendHandler;
    }

    public long lastUsedNanos() {
        return lastUsedNanos;
    }

    public void markLeased() {
        this.leased = true;
    }

    public boolean isLeased() {
        return leased;
    }

    public void release(boolean reusable) {
        if (!leased) {
            return;
        }
        this.leased = false;
        this.lastUsedNanos = System.nanoTime();
        ownerPool.release(this, reusable);
    }
}