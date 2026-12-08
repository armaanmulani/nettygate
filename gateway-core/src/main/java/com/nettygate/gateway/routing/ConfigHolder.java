package com.nettygate.gateway.routing;

import com.nettygate.common.model.ConfigSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicReference;

public class ConfigHolder {

    private static final Logger log = LoggerFactory.getLogger(ConfigHolder.class);

    private final AtomicReference<RouteTable> tableRef;

    public ConfigHolder(ConfigSnapshot initialSnapshot) {
        this.tableRef = new AtomicReference<>(RouteTable.fromSnapshot(initialSnapshot));
    }

    /**
     * Lock-free hot-path lookup. Call once per request.
     */
    public RouteTable current() {
        return tableRef.get();
    }

    /**
     * Validates and atomically swaps the active RouteTable if the incoming version is newer.
     */
    public boolean swap(ConfigSnapshot newSnapshot) {
        RouteTable nextTable = RouteTable.fromSnapshot(newSnapshot);
        while (true) {
            RouteTable current = tableRef.get();
            if (nextTable.version() <= current.version()) {
                log.debug("Ignoring stale config version {} (current={})", nextTable.version(), current.version());
                return false;
            }
            if (tableRef.compareAndSet(current, nextTable)) {
                log.info("Swapped active RouteTable to version {}", nextTable.version());
                return true;
            }
        }
    }
}