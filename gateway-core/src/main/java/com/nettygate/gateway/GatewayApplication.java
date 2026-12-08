package com.nettygate.gateway;

import com.nettygate.gateway.config.GatewayConfig;
import com.nettygate.gateway.server.GatewayServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GatewayApplication {

    private static final Logger log = LoggerFactory.getLogger(GatewayApplication.class);

    public static void main(String[] args) {
        GatewayConfig config = GatewayConfig.load();
        GatewayServer server = new GatewayServer(config);

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "nettygate-shutdown-hook"));

        try {
            server.start();
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Main thread interrupted, exiting.");
        }
    }
}