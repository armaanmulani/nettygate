package com.nettygate.gateway.proxy;

import io.netty.handler.codec.http.*;
import io.netty.util.AsciiString;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

public final class HttpHeaderRewriter {

    public static final AsciiString X_FORWARDED_FOR = AsciiString.cached("X-Forwarded-For");
    public static final AsciiString X_FORWARDED_PROTO = AsciiString.cached("X-Forwarded-Proto");
    public static final AsciiString X_REQUEST_ID = AsciiString.cached("X-Request-Id");

    private static final Set<AsciiString> HOP_BY_HOP_HEADERS = Set.of(
            HttpHeaderNames.CONNECTION,
            HttpHeaderNames.KEEP_ALIVE,
            HttpHeaderNames.PROXY_AUTHENTICATE,
            HttpHeaderNames.PROXY_AUTHORIZATION,
            HttpHeaderNames.TE,
            HttpHeaderNames.TRAILER,
            HttpHeaderNames.TRANSFER_ENCODING,
            HttpHeaderNames.UPGRADE
    );

    private static final AtomicLong REQUEST_COUNTER = new AtomicLong(0);

    private HttpHeaderRewriter() {}

    /**
     * Strips hop-by-hop headers, injects proxy forwarding headers, and ensures X-Request-Id exists.
     * Returns the resolved X-Request-Id.
     */
    public static String rewriteRequest(HttpRequest request, String clientIp, String proto) {
        HttpHeaders headers = request.headers();
        stripHopByHopHeaders(headers);

        // Append client IP to X-Forwarded-For
        if (clientIp != null && !clientIp.isBlank()) {
            String existingXff = headers.get(X_FORWARDED_FOR);
            if (existingXff == null || existingXff.isBlank()) {
                headers.set(X_FORWARDED_FOR, clientIp);
            } else {
                headers.set(X_FORWARDED_FOR, existingXff + ", " + clientIp);
            }
        }

        // Set X-Forwarded-Proto if not already set
        if (!headers.contains(X_FORWARDED_PROTO)) {
            headers.set(X_FORWARDED_PROTO, proto);
        }

        // Append Via header
        String existingVia = headers.get(HttpHeaderNames.VIA);
        headers.set(HttpHeaderNames.VIA, existingVia == null ? "1.1 nettygate" : existingVia + ", 1.1 nettygate");

        // Ensure X-Request-Id
        String requestId = headers.get(X_REQUEST_ID);
        if (requestId == null || requestId.isBlank()) {
            requestId = "ng-" + Long.toHexString(System.currentTimeMillis()) + "-" + REQUEST_COUNTER.incrementAndGet();
            headers.set(X_REQUEST_ID, requestId);
        }

        // Phase 2 closes upstream after each response (connection pooling comes in Phase 5)
        headers.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
        return requestId;
    }

    public static void rewriteResponse(HttpResponse response, String requestId, boolean keepClientAlive) {
        HttpHeaders headers = response.headers();
        stripHopByHopHeaders(headers);

        String existingVia = headers.get(HttpHeaderNames.VIA);
        headers.set(HttpHeaderNames.VIA, existingVia == null ? "1.1 nettygate" : existingVia + ", 1.1 nettygate");

        if (requestId != null && !requestId.isBlank()) {
            headers.set(X_REQUEST_ID, requestId);
        }

        if (keepClientAlive) {
            headers.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
        } else {
            headers.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        }
    }

    static void stripHopByHopHeaders(HttpHeaders headers) {
        // First collect any custom headers nominated inside the Connection header
        List<String> dynamicHopHeaders = new ArrayList<>();
        for (String connVal : headers.getAll(HttpHeaderNames.CONNECTION)) {
            for (String token : connVal.split(",")) {
                String trimmed = token.trim();
                if (!trimmed.isEmpty()) {
                    dynamicHopHeaders.add(trimmed);
                }
            }
        }

        for (AsciiString hopHeader : HOP_BY_HOP_HEADERS) {
            headers.remove(hopHeader);
        }
        for (String dynamicHeader : dynamicHopHeaders) {
            headers.remove(dynamicHeader);
        }
    }
}