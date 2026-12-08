package com.nettygate.gateway.util;

import io.netty.util.AttributeKey;

public final class RequestAttributes {

    private RequestAttributes() {}

    public static final AttributeKey<Long> START_NANOS = AttributeKey.valueOf("ng.startNanos");
    public static final AttributeKey<String> REQUEST_ID = AttributeKey.valueOf("ng.requestId");
    public static final AttributeKey<String> ROUTE_ID = AttributeKey.valueOf("ng.routeId");
    public static final AttributeKey<String> UPSTREAM_ADDR = AttributeKey.valueOf("ng.upstreamAddr");
    public static final AttributeKey<String> METHOD = AttributeKey.valueOf("ng.method");
    public static final AttributeKey<String> PATH = AttributeKey.valueOf("ng.path");
    public static final AttributeKey<Integer> RESPONSE_BYTES = AttributeKey.valueOf("ng.responseBytes");
}