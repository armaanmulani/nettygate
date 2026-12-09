package com.nettygate.gateway.security;

import com.nettygate.common.model.AuthPolicy;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.config.GatewayConfig.PoolConfig;
import com.nettygate.gateway.config.GatewayConfig.RedisConfig;
import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import com.nettygate.gateway.config.GatewayConfig.SecurityConfig;
import com.nettygate.gateway.config.GatewayConfig.ServerConfig;
import com.nettygate.gateway.server.GatewayServer;
import com.sun.net.httpserver.HttpServer;
import io.netty.util.ResourceLeakDetector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SecurityAuthTest {

    private static final String SECRET = "nettygate-test-secret-key-minimum-32-bytes!!";
    private static final String ISSUER = "nettygate-auth";

    @BeforeAll
    static void enableParanoidLeakDetection() {
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    }

    @Test
    void jwtAndApiKeyAuthEnforceIdentityRolesAndAntiSpoofing() throws Exception {
        HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        upstream.createContext("/secure/data", exchange -> {
            String sub = exchange.getRequestHeaders().getFirst("X-Authenticated-Subject");
            String roles = exchange.getRequestHeaders().getFirst("X-Authenticated-Roles");
            byte[] body = ("{\"sub\":\"" + sub + "\",\"roles\":\"" + roles + "\"}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        upstream.createContext("/partner/info", exchange -> {
            String sub = exchange.getRequestHeaders().getFirst("X-Authenticated-Subject");
            byte[] body = ("{\"partner\":\"" + sub + "\"}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        upstream.start();

        UpstreamGroup group = new UpstreamGroup("sec-group", "ROUND_ROBIN", List.of(
                new UpstreamTarget("b1", "127.0.0.1", upstream.getAddress().getPort(), 1)
        ));

        SecurityConfig secCfg = new SecurityConfig(
                SECRET,
                ISSUER,
                Map.of("valid-partner-key", new AuthManager.ApiKeyPrincipal("acme-corp", List.of("PARTNER")))
        );

        GatewayConfig config = new GatewayConfig(
                new ServerConfig(0, 0, 1, 2, 1024 * 1024, 1000, false),
                PoolConfig.defaults(),
                ResilienceConfig.defaults(),
                new RedisConfig(false, "127.0.0.1", 6379, 50L),
                secCfg,
                Map.of("sec-group", group),
                List.of(
                        new Route("jwt-route", "", "/secure", "sec-group", false, 2000, null, null,
                                new AuthPolicy("JWT", null, List.of("ADMIN"))),
                        new Route("apikey-route", "", "/partner", "sec-group", false, 2000, null, null,
                                new AuthPolicy("API_KEY", "X-Api-Key", List.of("PARTNER")))
                )
        );

        GatewayServer gateway = new GatewayServer(config);
        int port = gateway.start();

        try {
            HttpClient client = HttpClient.newHttpClient();
            long futureExp = Instant.now().plusSeconds(300).getEpochSecond();
            long pastExp = Instant.now().minusSeconds(60).getEpochSecond();

            String adminJwt = mintJwt("armaan", List.of("ADMIN", "USER"), ISSUER, futureExp, SECRET);
            String userJwt = mintJwt("bob", List.of("USER"), ISSUER, futureExp, SECRET);
            String expiredJwt = mintJwt("armaan", List.of("ADMIN"), ISSUER, pastExp, SECRET);

            // 1. Valid ADMIN JWT passes & overwrites spoofed X-Authenticated-Subject
            HttpResponse<String> okRes = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/secure/data"))
                            .header("Authorization", "Bearer " + adminJwt)
                            .header("X-Authenticated-Subject", "evil-spoofed-user")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(okRes.statusCode()).isEqualTo(200);
            assertThat(okRes.body()).contains("\"sub\":\"armaan\"").contains("ADMIN,USER");

            // 2. Valid JWT lacking ADMIN role -> 403 Forbidden
            HttpResponse<String> forbiddenRes = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/secure/data"))
                            .header("Authorization", "Bearer " + userJwt)
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(forbiddenRes.statusCode()).isEqualTo(403);

            // 3. Expired JWT -> 401 Unauthorized
            HttpResponse<String> expiredRes = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/secure/data"))
                            .header("Authorization", "Bearer " + expiredJwt)
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(expiredRes.statusCode()).isEqualTo(401);

            // 4. Valid API Key -> 200 OK
            HttpResponse<String> apiKeyRes = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/partner/info"))
                            .header("X-Api-Key", "valid-partner-key")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(apiKeyRes.statusCode()).isEqualTo(200);
            assertThat(apiKeyRes.body()).contains("\"partner\":\"acme-corp\"");
        } finally {
            gateway.stop();
            upstream.stop(0);
        }
    }

    private static String mintJwt(String sub, List<String> roles, String iss, long exp, String secret) throws Exception {
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        String headerJson = "{\"alg\":\"HS256\",\"typ\":\"JWT\"}";
        String rolesJson = "[\"" + String.join("\",\"", roles) + "\"]";
        String payloadJson = "{\"sub\":\"" + sub + "\",\"iss\":\"" + iss + "\",\"exp\":" + exp + ",\"roles\":" + rolesJson + "}";

        String signingInput = enc.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8)) + "."
                + enc.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));

        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        String sig = enc.encodeToString(mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));
        return signingInput + "." + sig;
    }
}
