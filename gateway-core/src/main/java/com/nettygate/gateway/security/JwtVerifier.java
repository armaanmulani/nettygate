package com.nettygate.gateway.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

public final class JwtVerifier {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();

    private final byte[] hmacSecret;
    private final String expectedIssuer;

    public JwtVerifier(String hmacSecret, String expectedIssuer) {
        this.hmacSecret = hmacSecret != null ? hmacSecret.getBytes(StandardCharsets.UTF_8) : new byte[0];
        this.expectedIssuer = expectedIssuer;
    }

    public AuthResult verify(String token) {
        if (token == null || token.isBlank()) {
            return AuthResult.unauthorized("missing_token", "Bearer token is required");
        }
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            return AuthResult.unauthorized("malformed_token", "JWT must have 3 segments");
        }

        try {
            byte[] headerBytes = URL_DECODER.decode(parts[0]);
            JsonNode header = MAPPER.readTree(headerBytes);
            String alg = header.path("alg").asText("");
            if (!"HS256".equals(alg)) {
                return AuthResult.unauthorized("unsupported_alg", "Only HS256 JWTs are supported");
            }

            byte[] signingInput = (parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII);
            byte[] expectedSig = computeHmacSha256(signingInput);
            byte[] actualSig = URL_DECODER.decode(parts[2]);

            if (!MessageDigest.isEqual(expectedSig, actualSig)) {
                return AuthResult.unauthorized("invalid_signature", "JWT signature verification failed");
            }

            JsonNode claims = MAPPER.readTree(URL_DECODER.decode(parts[1]));
            long nowEpoch = Instant.now().getEpochSecond();

            if (claims.has("exp") && nowEpoch >= claims.get("exp").asLong()) {
                return AuthResult.unauthorized("token_expired", "JWT has expired");
            }
            if (claims.has("nbf") && nowEpoch < claims.get("nbf").asLong()) {
                return AuthResult.unauthorized("token_not_yet_valid", "JWT is not valid yet");
            }
            if (expectedIssuer != null && !expectedIssuer.isBlank()) {
                String iss = claims.path("iss").asText("");
                if (!expectedIssuer.equals(iss)) {
                    return AuthResult.unauthorized("invalid_issuer", "JWT issuer mismatch");
                }
            }

            String subject = claims.path("sub").asText("anonymous");
            List<String> roles = new ArrayList<>();
            JsonNode rolesNode = claims.get("roles");
            if (rolesNode != null && rolesNode.isArray()) {
                for (JsonNode r : rolesNode) {
                    roles.add(r.asText());
                }
            }
            return AuthResult.allow(subject, roles);
        } catch (Exception e) {
            return AuthResult.unauthorized("invalid_token", "Failed to parse or verify JWT");
        }
    }

    private byte[] computeHmacSha256(byte[] data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(hmacSecret, "HmacSHA256"));
        return mac.doFinal(data);
    }
}
