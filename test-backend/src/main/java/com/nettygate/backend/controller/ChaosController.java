package com.nettygate.backend.controller;

import com.nettygate.backend.config.ChaosState;
import com.nettygate.backend.model.ChaosConfig;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@RestController
@RequestMapping("/chaos")
public class ChaosController {

    private final ChaosState chaosState;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "chaos-crash-scheduler");
        t.setDaemon(true);
        return t;
    });

    public ChaosController(ChaosState chaosState) {
        this.chaosState = chaosState;
    }

    @GetMapping
    public ChaosConfig getChaos() {
        return chaosState.current();
    }

    @PostMapping
    public ChaosConfig setChaos(@RequestBody ChaosConfig request) {
        return chaosState.update(request);
    }

    @PostMapping("/reset")
    public ChaosConfig resetChaos() {
        return chaosState.reset();
    }

    @PostMapping("/crash")
    public ResponseEntity<Map<String, Object>> crash(@RequestParam(defaultValue = "200") long delayMs) {
        long clamped = Math.clamp(delayMs, 50, 10_000);
        scheduler.schedule(() -> Runtime.getRuntime().halt(1), clamped, TimeUnit.MILLISECONDS);
        return ResponseEntity.accepted().body(Map.of(
                "status", "crashing",
                "delayMs", clamped
        ));
    }
}