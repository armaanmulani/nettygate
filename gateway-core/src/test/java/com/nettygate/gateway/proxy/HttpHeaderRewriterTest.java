package com.nettygate.gateway.proxy;

import io.netty.handler.codec.http.*;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class HttpHeaderRewriterTest {

    @Test
    void stripsStandardAndDynamicHopByHopHeaders() {
        DefaultFullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/ping");
        req.headers().set(HttpHeaderNames.CONNECTION, "keep-alive, X-Custom-Hop, X-Another");
        req.headers().set(HttpHeaderNames.KEEP_ALIVE, "timeout=5");
        req.headers().set(HttpHeaderNames.PROXY_AUTHORIZATION, "Basic abc");
        req.headers().set(HttpHeaderNames.TE, "trailers");
        req.headers().set(HttpHeaderNames.UPGRADE, "websocket");
        req.headers().set("X-Custom-Hop", "secret");
        req.headers().set("X-Another", "123");
        req.headers().set("X-Keep-Me", "preserved");

        try {
            String requestId = HttpHeaderRewriter.rewriteRequest(req, "10.0.0.5", "http");

            assertThat(requestId).startsWith("ng-");
            assertThat(req.headers().contains(HttpHeaderNames.KEEP_ALIVE)).isFalse();
            assertThat(req.headers().contains(HttpHeaderNames.PROXY_AUTHORIZATION)).isFalse();
            assertThat(req.headers().contains(HttpHeaderNames.TE)).isFalse();
            assertThat(req.headers().contains(HttpHeaderNames.UPGRADE)).isFalse();
            assertThat(req.headers().contains("X-Custom-Hop")).isFalse();
            assertThat(req.headers().contains("X-Another")).isFalse();

            assertThat(req.headers().get("X-Keep-Me")).isEqualTo("preserved");
            assertThat(req.headers().get("X-Forwarded-For")).isEqualTo("10.0.0.5");
            assertThat(req.headers().get("X-Forwarded-Proto")).isEqualTo("http");
            assertThat(req.headers().get(HttpHeaderNames.VIA)).isEqualTo("1.1 nettygate");
            assertThat(req.headers().get("X-Request-Id")).isEqualTo(requestId);
        } finally {
            req.release();
        }
    }

    @Test
    void appendsToExistingXForwardedForAndPreservesIncomingRequestId() {
        DefaultFullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/ping");
        req.headers().set("X-Forwarded-For", "203.0.113.10");
        req.headers().set("X-Request-Id", "client-req-999");

        try {
            String requestId = HttpHeaderRewriter.rewriteRequest(req, "10.0.0.2", "https");

            assertThat(requestId).isEqualTo("client-req-999");
            assertThat(req.headers().get("X-Forwarded-For")).isEqualTo("203.0.113.10, 10.0.0.2");
            assertThat(req.headers().get("X-Forwarded-Proto")).isEqualTo("https");
        } finally {
            req.release();
        }
    }
}