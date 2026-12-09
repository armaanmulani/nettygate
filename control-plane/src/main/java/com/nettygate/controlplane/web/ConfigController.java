package com.nettygate.controlplane.web;

import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.common.model.Route;
import com.nettygate.common.model.UpstreamGroup;
import com.nettygate.controlplane.service.ConfigManagementService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1")
public class ConfigController {

    private final ConfigManagementService service;

    public ConfigController(ConfigManagementService service) {
        this.service = service;
    }

    @GetMapping("/config/snapshot")
    public ResponseEntity<ConfigSnapshot> getSnapshot() {
        return ResponseEntity.ok(service.currentSnapshot());
    }

    @PutMapping("/upstreams/{name}")
    public ResponseEntity<ConfigSnapshot> upsertUpstream(
            @PathVariable("name") String name,
            @RequestBody UpstreamGroup body
    ) {
        UpstreamGroup normalized = new UpstreamGroup(name, body.loadBalancerAlgorithm(), body.targets());
        return ResponseEntity.ok(service.upsertUpstreamGroup(normalized));
    }

    @PutMapping("/routes/{id}")
    public ResponseEntity<ConfigSnapshot> upsertRoute(
            @PathVariable("id") String id,
            @RequestBody Route body
    ) {
        Route normalized = new Route(
                id, body.host(), body.pathPrefix(), body.upstreamGroupName(),
                body.stripPrefix(), body.timeoutMs(), body.retryPolicy(),
                body.rateLimit(), body.auth()
        );
        return ResponseEntity.ok(service.upsertRoute(normalized));
    }

    @DeleteMapping("/routes/{id}")
    public ResponseEntity<ConfigSnapshot> deleteRoute(@PathVariable("id") String id) {
        return ResponseEntity.ok(service.deleteRoute(id));
    }
}
