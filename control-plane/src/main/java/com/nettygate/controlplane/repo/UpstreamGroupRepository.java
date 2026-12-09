package com.nettygate.controlplane.repo;

import com.nettygate.controlplane.domain.UpstreamGroupEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface UpstreamGroupRepository extends JpaRepository<UpstreamGroupEntity, String> {}
