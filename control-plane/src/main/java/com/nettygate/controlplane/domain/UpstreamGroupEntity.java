package com.nettygate.controlplane.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "upstream_groups")
public class UpstreamGroupEntity {

    @Id
    private String name;

    private String lbStrategy;

    @Column(columnDefinition = "TEXT")
    private String targetsJson;

    public UpstreamGroupEntity() {}

    public UpstreamGroupEntity(String name, String lbStrategy, String targetsJson) {
        this.name = name;
        this.lbStrategy = lbStrategy;
        this.targetsJson = targetsJson;
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getLbStrategy() { return lbStrategy; }
    public void setLbStrategy(String lbStrategy) { this.lbStrategy = lbStrategy; }
    public String getTargetsJson() { return targetsJson; }
    public void setTargetsJson(String targetsJson) { this.targetsJson = targetsJson; }
}
