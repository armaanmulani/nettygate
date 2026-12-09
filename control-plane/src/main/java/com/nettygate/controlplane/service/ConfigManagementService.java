package com.nettygate.controlplane.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nettygate.common.model.*;
import com.nettygate.controlplane.domain.ConfigVersionEntity;
import com.nettygate.controlplane.domain.RouteEntity;
import com.nettygate.controlplane.domain.UpstreamGroupEntity;
import com.nettygate.controlplane.repo.ConfigVersionRepository;
import com.nettygate.controlplane.repo.RouteRepository;
import com.nettygate.controlplane.repo.UpstreamGroupRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class ConfigManagementService {

    private static final Logger log = LoggerFactory.getLogger(ConfigManagementService.class);

    private final ConfigVersionRepository versionRepo;
    private final UpstreamGroupRepository upstreamRepo;
    private final RouteRepository routeRepo;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String configTopic;

    public ConfigManagementService(
            ConfigVersionRepository versionRepo,
            UpstreamGroupRepository upstreamRepo,
            RouteRepository routeRepo,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${nettygate.kafka.config-topic:nettygate.config.events}") String configTopic
    ) {
        this.versionRepo = versionRepo;
        this.upstreamRepo = upstreamRepo;
        this.routeRepo = routeRepo;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.configTopic = configTopic;
    }

    @Transactional
    public ConfigSnapshot upsertUpstreamGroup(UpstreamGroup group) {
        try {
            String targetsJson = objectMapper.writeValueAsString(group.targets());
            upstreamRepo.save(new UpstreamGroupEntity(group.name(), group.loadBalancerAlgorithm(), targetsJson));
            long newVersion = incrementVersion();
            publishConfigUpdatedEvent(newVersion, "UPSERT_UPSTREAM:" + group.name());
            return currentSnapshot();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to upsert upstream group", e);
        }
    }

    @Transactional
    public ConfigSnapshot upsertRoute(Route route) {
        try {
            RouteEntity entity = new RouteEntity();
            entity.setId(route.id());
            entity.setHost(route.host() != null ? route.host() : "");
            entity.setPathPrefix(route.pathPrefix());
            entity.setUpstreamGroupName(route.upstreamGroupName());
            entity.setStripPrefix(route.stripPrefix());
            entity.setTimeoutMs(route.timeoutMs());
            entity.setRetryPolicy(route.retryPolicy());
            entity.setRateLimitJson(route.rateLimit() != null ? objectMapper.writeValueAsString(route.rateLimit()) : null);
            entity.setAuthJson(route.auth() != null ? objectMapper.writeValueAsString(route.auth()) : null);
            routeRepo.save(entity);

            long newVersion = incrementVersion();
            publishConfigUpdatedEvent(newVersion, "UPSERT_ROUTE:" + route.id());
            return currentSnapshot();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to upsert route", e);
        }
    }

    @Transactional
    public ConfigSnapshot deleteRoute(String routeId) {
        if (routeRepo.existsById(routeId)) {
            routeRepo.deleteById(routeId);
            long newVersion = incrementVersion();
            publishConfigUpdatedEvent(newVersion, "DELETE_ROUTE:" + routeId);
        }
        return currentSnapshot();
    }

    @Transactional(readOnly = true)
    public ConfigSnapshot currentSnapshot() {
        long version = versionRepo.findById(1).map(ConfigVersionEntity::getVersion).orElse(0L);
        Map<String, UpstreamGroup> groups = new LinkedHashMap<>();
        for (UpstreamGroupEntity e : upstreamRepo.findAll()) {
            groups.put(e.getName(), toUpstreamGroup(e));
        }
        List<Route> routes = routeRepo.findAll().stream().map(this::toRoute).toList();
        return new ConfigSnapshot(version, Instant.now(), groups, routes);
    }

    private long incrementVersion() {
        ConfigVersionEntity v = versionRepo.findById(1)
                .orElseGet(() -> new ConfigVersionEntity(0L, Instant.now()));
        long next = v.getVersion() + 1;
        v.setVersion(next);
        v.setUpdatedAt(Instant.now());
        versionRepo.save(v);
        return next;
    }

    private void publishConfigUpdatedEvent(long version, String reason) {
        String payload = "{\"version\":" + version + ",\"reason\":\"" + reason + "\",\"timestamp\":\"" + Instant.now() + "\"}";
        try {
            kafkaTemplate.send(configTopic, "global", payload);
        } catch (Exception e) {
            log.warn("Kafka publish failed for version={} (data planes will converge via HTTP poll): {}", version, e.getMessage());
        }
    }

    private UpstreamGroup toUpstreamGroup(UpstreamGroupEntity e) {
        try {
            List<UpstreamTarget> targets = objectMapper.readValue(e.getTargetsJson(), new TypeReference<>() {});
            return new UpstreamGroup(e.getName(), e.getLbStrategy(), targets);
        } catch (Exception ex) {
            throw new IllegalStateException("Corrupt upstream targets JSON for " + e.getName(), ex);
        }
    }

    private Route toRoute(RouteEntity e) {
        try {
            RateLimitPolicy rl = e.getRateLimitJson() != null
                    ? objectMapper.readValue(e.getRateLimitJson(), RateLimitPolicy.class) : null;
            AuthPolicy auth = e.getAuthJson() != null
                    ? objectMapper.readValue(e.getAuthJson(), AuthPolicy.class) : null;
            return new Route(
                    e.getId(), e.getHost(), e.getPathPrefix(), e.getUpstreamGroupName(),
                    e.isStripPrefix(), e.getTimeoutMs(), e.getRetryPolicy(), rl, auth
            );
        } catch (Exception ex) {
            throw new IllegalStateException("Corrupt route policy JSON for " + e.getId(), ex);
        }
    }
}
