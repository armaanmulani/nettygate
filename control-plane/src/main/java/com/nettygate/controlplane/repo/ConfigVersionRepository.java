package com.nettygate.controlplane.repo;

import com.nettygate.controlplane.domain.ConfigVersionEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ConfigVersionRepository extends JpaRepository<ConfigVersionEntity, Integer> {}
