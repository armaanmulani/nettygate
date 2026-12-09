package com.nettygate.gateway.sync;

import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.common.model.UpstreamTarget;
import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.config.GatewayConfig.*;
import com.nettygate.gateway.server.GatewayServer;
import com.sun.net.httpserver.HttpServer;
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

class ControlPlaneSyncTest {

    @Test
    void gatewayDynamicallyHotSwapsRoutesFromControlPlaneSnapshot() throws Exception {
        // 1. Mock upstream backend
        HttpServer backend = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        backend.createContext("/hello", exchange -> {
            byte[] body = "hello-from-dynamic-upstream".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        backend.start();
        int backendPort = backend.getAddress().getPort();

        // 2. Mock Control Plane HTTP snapshot endpoint
        AtomicReference<String> snapshotPayload = new AtomicReference<>("""
                {
                  "version": 2,
                  "upstreamGroups": {
                    "dyn-group": {
                      "name": "dyn-group",
                      "loadBalancerAlgorithm": "ROUND_ROBIN",
                      "targets": [{"id": "b1", "host": "127.0.0.1", "port": %d, "weight": 1}]
                    }
                  },
                  "routes": [
                    {
                      "id": "dyn-route",
                      "host": "",
                      "pathPrefix": "/dyn",
                      "upstreamGroupName": "dyn-group",
                      "stripPrefix": true,
                      "timeoutMs": 2000
                    }
                  ]
                }
                """.formatted(backendPort));

        HttpServer mockControlPlane = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockControlPlane.createContext("/api/v1/config/snapshot", exchange -> {
            byte[] body = snapshotPayload.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        mockControlPlane.start();
        int cpPort = mockControlPlane.getAddress().getPort();

        // Start gateway initially with an empty/placeholder route and ControlPlane sync enabled (fast 100ms poll)
        GatewayConfig config = new GatewayConfig(
                new ServerConfig(0, 0, 1, 2, 1024 * 1024, 1000, false),
                PoolConfig.defaults(),
                ResilienceConfig.defaults(),
                new RedisConfig(false, "127.0.0.1", 6379, 50L),
                SecurityConfig.defaults(),
                new ControlPlaneConfig(true, "http://127.0.0.1:" + cpPort, "", "nettygate.config.events", 100L),
                Map.of("init", new UpstreamGroup("init", "ROUND_ROBIN", List.of(new UpstreamTarget("b1", "127.0.0.1", backendPort, 1)))),
                List.of(new Route("init-route", "", "/init", "init", false, 1000, null))
        );

        GatewayServer gateway = new GatewayServer(config);
        int gatewayPort = gateway.start();

        try {
            HttpClient client = HttpClient.newHttpClient();
            // Poll briefly until background sync applies version 1
            HttpResponse<String> res = null;
            for (int i = 0; i < 20; i++) {
                res = client.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gatewayPort + "/dyn/hello")).GET().build(),
                        HttpResponse.BodyHandlers.ofString()
                );
                if (res.statusCode() == 200) break;
                Thread.sleep(100);
            }
            assertThat(res).isNotNull();
            assertThat(res.statusCode()).isEqualTo(200);
            assertThat(res.body()).isEqualTo("hello-from-dynamic-upstream");
        } finally {
            gateway.stop();
            mockControlPlane.stop(0);
            backend.stop(0);
        }
    }
}
