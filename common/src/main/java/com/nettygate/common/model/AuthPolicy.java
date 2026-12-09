package com.nettygate.common.model;

import java.util.List;

public record AuthPolicy(
        String mode,
        String headerName,
        List<String> requiredRoles
) {
    public AuthPolicy {
        if (mode == null || mode.isBlank()) {
            mode = "NONE";
        }
        if (headerName == null || headerName.isBlank()) {
            headerName = "X-Api-Key";
        }
        if (requiredRoles == null) {
            requiredRoles = List.of();
        }
    }
}
