package com.nettygate.backend.config;

import com.nettygate.backend.model.ChaosConfig;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class ChaosState {
    private final AtomicReference<ChaosConfig> config = new AtomicReference<>(ChaosConfig.normal());

    public ChaosConfig current() {
        return config.get();
    }

    public ChaosConfig update(ChaosConfig next) {
        config.set(next);
        return next;
    }

    public ChaosConfig reset() {
        ChaosConfig clean = ChaosConfig.normal();
        config.set(clean);
        return clean;
    }
}