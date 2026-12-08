package com.nettygate.gateway.proxy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.handler.codec.http.*;

import java.nio.charset.StandardCharsets;

public final class ErrorResponses {

    private ErrorResponses() {}

    public static FullHttpResponse build(HttpResponseStatus status, String code, String message, String requestId) {
        String json = String.format(
                "{\"error\":\"%s\",\"message\":\"%s\",\"status\":%d,\"requestId\":\"%s\"}",
                code, message, status.code(), requestId == null ? "" : requestId
        );
        ByteBuf content = Unpooled.copiedBuffer(json, StandardCharsets.UTF_8);
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=UTF-8");
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());
        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        if (requestId != null && !requestId.isBlank()) {
            response.headers().set("X-Request-Id", requestId);
        }
        return response;
    }

    public static void sendAndClose(Channel channel, HttpResponseStatus status, String code, String message, String requestId) {
        if (channel != null && channel.isActive()) {
            FullHttpResponse response = build(status, code, message, requestId);
            channel.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        }
    }
}