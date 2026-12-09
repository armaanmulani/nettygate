package com.nettygate.gateway.security;

import com.nettygate.common.model.AuthPolicy;
import com.nettygate.common.model.Route;
import com.nettygate.gateway.config.GatewayConfig.SecurityConfig;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;

public final class AuthManager {

    public static final String HEADER_AUTH_SUBJECT = "X-Authenticated-Subject";
    public static final String HEADER_AUTH_ROLES = "X-Authenticated-Roles";

    private final JwtVerifier jwtVerifier;
    private final Map<String, ApiKeyPrincipal> apiKeys;

    public record ApiKeyPrincipal(String subject, List<String> roles) {}

    public AuthManager(SecurityConfig securityConfig) {
        SecurityConfig cfg = securityConfig != null ? securityConfig : SecurityConfig.defaults();
        this.jwtVerifier = new JwtVerifier(cfg.jwtSecret(), cfg.jwtIssuer());
        this.apiKeys = cfg.apiKeys() != null ? cfg.apiKeys() : Map.of();
    }

    public AuthResult authenticate(Route route, FullHttpRequest request) {
        // Always strip spoofing headers from untrusted external clients first
        request.headers().remove(HEADER_AUTH_SUBJECT);
        request.headers().remove(HEADER_AUTH_ROLES);

        AuthPolicy policy = route.auth();
        if (policy == null || "NONE".equalsIgnoreCase(policy.mode())) {
            return AuthResult.allow("anonymous", List.of());
        }

        String mode = policy.mode().toUpperCase();
        AuthResult result = switch (mode) {
            case "JWT" -> authenticateJwt(request);
            case "API_KEY" -> authenticateApiKey(request, policy.headerName());
            case "JWT_OR_API_KEY" -> {
                String authHeader = request.headers().get(HttpHeaderNames.AUTHORIZATION);
                if (authHeader != null && authHeader.startsWith("Bearer ")) {
                    yield authenticateJwt(request);
                }
                yield authenticateApiKey(request, policy.headerName());
            }
            default -> AuthResult.unauthorized("invalid_auth_mode", "Unsupported route auth mode: " + mode);
        };

        if (!result.authenticated()) {
            return result;
        }

        if (!policy.requiredRoles().isEmpty() && !result.roles().containsAll(policy.requiredRoles())) {
            return AuthResult.forbidden("insufficient_permissions", "Missing required role(s)");
        }

        request.headers().set(HEADER_AUTH_SUBJECT, result.subject());
        if (!result.roles().isEmpty()) {
            request.headers().set(HEADER_AUTH_ROLES, String.join(",", result.roles()));
        }
        return result;
    }

    private AuthResult authenticateJwt(FullHttpRequest request) {
        String authHeader = request.headers().get(HttpHeaderNames.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            return AuthResult.unauthorized("missing_bearer_token", "Authorization: Bearer <token> header required");
        }
        String token = authHeader.substring("Bearer ".length()).trim();
        return jwtVerifier.verify(token);
    }

    private AuthResult authenticateApiKey(FullHttpRequest request, String headerName) {
        String presentedKey = request.headers().get(headerName);
        if (presentedKey == null || presentedKey.isBlank()) {
            return AuthResult.unauthorized("missing_api_key", "Missing API key header: " + headerName);
        }

        byte[] presentedBytes = presentedKey.getBytes(StandardCharsets.UTF_8);
        for (Map.Entry<String, ApiKeyPrincipal> entry : apiKeys.entrySet()) {
            byte[] expectedBytes = entry.getKey().getBytes(StandardCharsets.UTF_8);
            if (MessageDigest.isEqual(expectedBytes, presentedBytes)) {
                ApiKeyPrincipal principal = entry.getValue();
                return AuthResult.allow(principal.subject(), principal.roles());
            }
        }
        return AuthResult.unauthorized("invalid_api_key", "Invalid API key");
    }
}
