package com.nettygate.controlplane.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "config_version")
public class ConfigVersionEntity {

    @Id
    private Integer id = 1;

    private long version;
    private Instant updatedAt;

    public ConfigVersionEntity() {}

    public ConfigVersionEntity(long version, Instant updatedAt) {
        this.id = 1;
        this.version = version;
        this.updatedAt = updatedAt;
    }

    public Integer getId() { return id; }
    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
