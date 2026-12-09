package com.nettygate.gateway.resilience;

import io.netty.handler.codec.http.FullHttpResponse;

public interface UpstreamAttemptListener {
    void onUpstreamResponse(FullHttpResponse response, boolean upstreamKeepAlive);
    void onUpstreamFailure(String errorCode, String errorMessage);
}
