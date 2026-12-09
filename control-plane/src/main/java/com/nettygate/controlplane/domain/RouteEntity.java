package com.nettygate.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "routes")
public class RouteEntity {

    @Id
    private String id;

    private String host;
    private String pathPrefix;
    private String upstreamGroupName;
    private boolean stripPrefix;
    private long timeoutMs;
    private String retryPolicy;

    @Column(columnDefinition = "TEXT")
    private String rateLimitJson;

    @Column(columnDefinition = "TEXT")
    private String authJson;

    public RouteEntity() {}

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public String getPathPrefix() { return pathPrefix; }
    public void setPathPrefix(String pathPrefix) { this.pathPrefix = pathPrefix; }
    public String getUpstreamGroupName() { return upstreamGroupName; }
    public void setUpstreamGroupName(String upstreamGroupName) { this.upstreamGroupName = upstreamGroupName; }
    public boolean isStripPrefix() { return stripPrefix; }
    public void setStripPrefix(boolean stripPrefix) { this.stripPrefix = stripPrefix; }
    public long getTimeoutMs() { return timeoutMs; }
    public void setTimeoutMs(long timeoutMs) { this.timeoutMs = timeoutMs; }
    public String getRetryPolicy() { return retryPolicy; }
    public void setRetryPolicy(String retryPolicy) { this.retryPolicy = retryPolicy; }
    public String getRateLimitJson() { return rateLimitJson; }
    public void setRateLimitJson(String rateLimitJson) { this.rateLimitJson = rateLimitJson; }
    public String getAuthJson() { return authJson; }
    public void setAuthJson(String authJson) { this.authJson = authJson; }
}
