package com.nettygate.gateway.routing;

import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;

public record RouteMatch(
        Route route,
        UpstreamGroup upstreamGroup,
        String rewrittenUri
) {}