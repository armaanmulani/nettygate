package com.nettygate.controlplane;

import com.nettygate.common.model.*;
import com.nettygate.controlplane.service.ConfigManagementService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:nettygate_cp_test;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.H2Dialect",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
class ConfigManagementServiceTest {

    @Autowired
    private ConfigManagementService service;

    @MockBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void mutationsIncrementMonotonicVersionAndProduceValidSnapshot() {
        ConfigSnapshot v1 = service.upsertUpstreamGroup(new UpstreamGroup(
                "cp-backends", "ROUND_ROBIN",
                List.of(new UpstreamTarget("b1", "127.0.0.1", 9001, 1))
        ));
        assertThat(v1.version()).isEqualTo(1L);
        assertThat(v1.upstreamGroups()).containsKey("cp-backends");

        ConfigSnapshot v2 = service.upsertRoute(new Route(
                "cp-route", "", "/cp-api", "cp-backends", true, 2500, null,
                new RateLimitPolicy("LOCAL", 100, 100, "IP", null, true),
                new AuthPolicy("JWT", null, List.of("ADMIN"))
        ));
        assertThat(v2.version()).isEqualTo(2L);
        assertThat(v2.routes()).hasSize(1);
        assertThat(v2.routes().get(0).auth().requiredRoles()).containsExactly("ADMIN");

        ConfigSnapshot v3 = service.deleteRoute("cp-route");
        assertThat(v3.version()).isEqualTo(3L);
        assertThat(v3.routes()).isEmpty();
    }
}
