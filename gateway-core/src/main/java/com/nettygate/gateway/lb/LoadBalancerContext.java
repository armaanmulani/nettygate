package com.nettygate.gateway.lb;

public record LoadBalancerContext(
        String hashKey,
        String clientIp,
        String requestPath
) {}