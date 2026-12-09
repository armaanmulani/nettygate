package com.nettygate.controlplane.repo;

import com.nettygate.controlplane.domain.RouteEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface RouteRepository extends JpaRepository<RouteEntity, String> {}
