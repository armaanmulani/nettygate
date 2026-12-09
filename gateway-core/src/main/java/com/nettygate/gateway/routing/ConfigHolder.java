package com.nettygate.gateway.routing;

import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.gateway.config.GatewayConfig.ResilienceConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicReference;

public final class ConfigHolder {

    private static final Logger log = LoggerFactory.getLogger(ConfigHolder.class);

    private final ResilienceConfig resilienceConfig;
    private final AtomicReference<RouteTable> activeTable;

    public ConfigHolder(ConfigSnapshot initialSnapshot) {
        this(initialSnapshot, ResilienceConfig.defaults());
    }

    public ConfigHolder(ConfigSnapshot initialSnapshot, ResilienceConfig resilienceConfig) {
        this.resilienceConfig = resilienceConfig != null ? resilienceConfig : ResilienceConfig.defaults();
        this.activeTable = new AtomicReference<>(RouteTable.fromSnapshot(initialSnapshot, this.resilienceConfig));
    }

    public RouteTable current() {
        return activeTable.get();
    }

    public synchronized boolean swap(ConfigSnapshot newSnapshot) {
        RouteTable current = activeTable.get();
        if (newSnapshot == null || newSnapshot.version() <= current.version()) {
            return false;
        }
        RouteTable nextTable = RouteTable.fromSnapshot(newSnapshot, resilienceConfig);
        activeTable.set(nextTable);
        log.info("Swapped active RouteTable to config version {}", nextTable.version());
        return true;
    }

    public synchronized RouteTable update(ConfigSnapshot newSnapshot) {
        if (!swap(newSnapshot)) {
            throw new IllegalArgumentException(
                    "Incoming config version must be greater than active version " + activeTable.get().version()
            );
        }
        return activeTable.get();
    }
}
