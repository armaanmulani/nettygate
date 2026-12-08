package com.nettygate.gateway.integration;

import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.server.GatewayServer;
import com.sun.net.httpserver.HttpServer;
import io.netty.util.ResourceLeakDetector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class ProxyIntegrationTest {

    private HttpServer mockUpstream;
    private GatewayServer gatewayServer;
    private int gatewayPort;
    private final AtomicReference<String> lastXff = new AtomicReference<>();
    private final AtomicReference<String> lastReqId = new AtomicReference<>();

    @BeforeAll
    static void enableParanoidLeakDetection() {
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    }

    @BeforeEach
    void setUp() throws Exception {
        mockUpstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockUpstream.createContext("/ping", exchange -> {
            lastXff.set(exchange.getRequestHeaders().getFirst("X-Forwarded-For"));
            lastReqId.set(exchange.getRequestHeaders().getFirst("X-Request-Id"));
            byte[] resp = "{\"status\":\"pong\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });
        mockUpstream.createContext("/echo", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        mockUpstream.start();

        int upstreamPort = mockUpstream.getAddress().getPort();
        UpstreamGroup defaultGroup = new UpstreamGroup(
                "default-group",
                "ROUND_ROBIN",
                List.of(new UpstreamTarget("t1", "127.0.0.1", upstreamPort, 1))
        );
        List<Route> routes = List.of(
                new Route("ping-route", "", "/ping", "default-group", false, 2000, null, null),
                new Route("echo-route", "", "/echo", "default-group", false, 2000, null, null)
        );

        GatewayConfig config = new GatewayConfig(
                new GatewayConfig.ServerConfig(0, 0, 1, 2, 1024 * 1024, 1000, false),
                GatewayConfig.PoolConfig.defaults(),
                Map.of("default-group", defaultGroup),
                routes
        );
        gatewayServer = new GatewayServer(config);
        gatewayPort = gatewayServer.start();
    }

    @AfterEach
    void tearDown() {
        if (gatewayServer != null) gatewayServer.stop();
        if (mockUpstream != null) mockUpstream.stop(0);
    }

    @Test
    void proxiesGetAndPostRequestsWithPooledReuseAndNoLeaks() throws Exception {
        HttpClient client = HttpClient.newHttpClient();

        // Fire 20 sequential requests so pooled upstream sockets are borrowed and returned repeatedly
        for (int i = 0; i < 20; i++) {
            HttpResponse<String> getResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gatewayPort + "/ping")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );

            assertThat(getResp.statusCode()).isEqualTo(200);
            assertThat(getResp.body()).isEqualTo("{\"status\":\"pong\"}");
            assertThat(getResp.headers().firstValue("X-Request-Id")).isPresent();
            assertThat(getResp.headers().firstValue("Via")).contains("1.1 nettygate");
            assertThat(lastXff.get()).isEqualTo("127.0.0.1");
            assertThat(lastReqId.get()).isEqualTo(getResp.headers().firstValue("X-Request-Id").orElseThrow());
        }

        HttpResponse<String> postResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gatewayPort + "/echo"))
                        .POST(HttpRequest.BodyPublishers.ofString("netty-payload"))
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );

        assertThat(postResp.statusCode()).isEqualTo(200);
        assertThat(postResp.body()).isEqualTo("netty-payload");
    }

    @Test
    void returns404WhenNoRouteMatches() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> resp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gatewayPort + "/unknown")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );

        assertThat(resp.statusCode()).isEqualTo(404);
        assertThat(resp.body()).contains("route_not_found");
    }

    @Test
    void returns502WhenUpstreamIsUnreachable() throws Exception {
        mockUpstream.stop(0);

        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> resp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gatewayPort + "/ping")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );

        assertThat(resp.statusCode()).isEqualTo(502);
        assertThat(resp.body()).contains("upstream_connect_failed");
    }
}