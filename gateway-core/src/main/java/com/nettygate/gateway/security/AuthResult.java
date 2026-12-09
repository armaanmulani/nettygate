package com.nettygate.gateway.security;

import java.util.List;

public record AuthResult(
        boolean authenticated,
        boolean forbidden,
        String subject,
        List<String> roles,
        String errorCode,
        String errorMessage
) {
    public static AuthResult allow(String subject, List<String> roles) {
        return new AuthResult(true, false, subject, roles != null ? roles : List.of(), null, null);
    }

    public static AuthResult unauthorized(String code, String message) {
        return new AuthResult(false, false, null, List.of(), code, message);
    }

    public static AuthResult forbidden(String code, String message) {
        return new AuthResult(false, true, null, List.of(), code, message);
    }
}
