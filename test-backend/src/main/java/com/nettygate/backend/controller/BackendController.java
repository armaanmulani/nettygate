package com.nettygate.backend.controller;

import com.nettygate.backend.config.ChaosState;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Arrays;
import java.util.Map;

@RestController
public class BackendController {

    private final String instanceId;
    private final ChaosState chaosState;

    public BackendController(
            @Value("${app.instance-id}") String instanceId,
            ChaosState chaosState
    ) {
        this.instanceId = instanceId;
        this.chaosState = chaosState;
    }

    @GetMapping("/ping")
    public Map<String, Object> ping() {
        return Map.of(
                "status", "ok",
                "instanceId", instanceId,
                "timestamp", Instant.now().toString()
        );
    }

    @GetMapping(value = "/echo/{size}", produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    public ResponseEntity<byte[]> echoSize(@PathVariable int size) {
        if (size < 0 || size > 50 * 1024 * 1024) {
            return ResponseEntity.badRequest().build();
        }
        byte[] payload = new byte[size];
        Arrays.fill(payload, (byte) 'A');
        return ResponseEntity.ok()
                .header("X-Instance-Id", instanceId)
                .body(payload);
    }

    @PostMapping("/echo")
    public ResponseEntity<byte[]> echoBody(@RequestBody(required = false) byte[] body) {
        byte[] responseBody = body == null ? new byte[0] : body;
        return ResponseEntity.ok()
                .header("X-Instance-Id", instanceId)
                .body(responseBody);
    }

    @GetMapping("/slow")
    public Map<String, Object> slow(@RequestParam(defaultValue = "100") long ms) {
        long clamped = Math.clamp(ms, 0, 60_000);
        try {
            Thread.sleep(clamped);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return Map.of(
                "status", "ok",
                "instanceId", instanceId,
                "sleptMs", clamped
        );
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        boolean healthy = chaosState.current().healthy();
        HttpStatus status = healthy ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE;
        return ResponseEntity.status(status).body(Map.of(
                "status", healthy ? "UP" : "DOWN",
                "instanceId", instanceId
        ));
    }
}