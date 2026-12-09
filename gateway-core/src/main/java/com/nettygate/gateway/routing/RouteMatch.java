package com.nettygate.gateway.routing;

import com.nettygate.common.model.Route;
import com.nettygate.gateway.lb.UpstreamCluster;

public record RouteMatch(
        Route route,
        UpstreamCluster upstreamCluster,
        String rewrittenUri
) {}
