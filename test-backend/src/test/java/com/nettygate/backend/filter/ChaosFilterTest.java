package com.nettygate.backend.filter;

import com.nettygate.backend.config.ChaosState;
import com.nettygate.backend.model.ChaosConfig;
import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ChaosFilterTest {

    @Test
    void injectsDeterministicErrorsWithFixedSeed() throws Exception {
        ChaosState state = new ChaosState();
        state.update(new ChaosConfig(0, 0, 50.0, true));

        Random seeded = new Random(42L);
        ChaosFilter filter = new ChaosFilter(state, () -> seeded, ms -> {});
        FilterChain chain = mock(FilterChain.class);

        int failures = 0;
        for (int i = 0; i < 100; i++) {
            MockHttpServletRequest req = new MockHttpServletRequest("GET", "/ping");
            MockHttpServletResponse res = new MockHttpServletResponse();
            filter.doFilter(req, res, chain);
            if (res.getStatus() == 500) {
                failures++;
            }
        }

        assertThat(failures).isBetween(40, 60);
        verify(chain, times(100 - failures)).doFilter(any(), any());
    }

    @Test
    void injectsLatencyWithJitter() throws Exception {
        ChaosState state = new ChaosState();
        state.update(new ChaosConfig(100, 20, 0.0, true));

        List<Long> recordedSleeps = new ArrayList<>();
        Random seeded = new Random(123L);
        ChaosFilter filter = new ChaosFilter(state, () -> seeded, recordedSleeps::add);
        FilterChain chain = mock(FilterChain.class);

        for (int i = 0; i < 10; i++) {
            filter.doFilter(
                    new MockHttpServletRequest("GET", "/ping"),
                    new MockHttpServletResponse(),
                    chain
            );
        }

        assertThat(recordedSleeps).hasSize(10);
        assertThat(recordedSleeps).allSatisfy(ms -> assertThat(ms).isBetween(80L, 120L));
    }

    @Test
    void neverFiltersChaosOrActuatorEndpoints() throws Exception {
        ChaosState state = new ChaosState();
        state.update(new ChaosConfig(500, 0, 100.0, false));

        List<Long> sleeps = new ArrayList<>();
        ChaosFilter filter = new ChaosFilter(state, () -> new Random(1L), sleeps::add);
        FilterChain chain = mock(FilterChain.class);

        MockHttpServletResponse chaosRes = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("POST", "/chaos"), chaosRes, chain);

        MockHttpServletResponse actuatorRes = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("GET", "/actuator/prometheus"), actuatorRes, chain);

        assertThat(sleeps).isEmpty();
        assertThat(chaosRes.getStatus()).isEqualTo(200);
        assertThat(actuatorRes.getStatus()).isEqualTo(200);
        verify(chain, times(2)).doFilter(any(), any());
    }
}