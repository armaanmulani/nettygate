package com.nettygate.backend.filter;

import com.nettygate.backend.config.ChaosState;
import com.nettygate.backend.model.ChaosConfig;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class ChaosFilter extends OncePerRequestFilter {

    private final ChaosState chaosState;
    private final Supplier<Random> randomSupplier;
    private final LongConsumer sleeper;

    @Autowired
    public ChaosFilter(ChaosState chaosState) {
        this(chaosState, ThreadLocalRandom::current, millis -> {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    // Package-private constructor for deterministic unit tests
    ChaosFilter(ChaosState chaosState, Supplier<Random> randomSupplier, LongConsumer sleeper) {
        this.chaosState = chaosState;
        this.randomSupplier = randomSupplier;
        this.sleeper = sleeper;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path.startsWith("/chaos") || path.startsWith("/actuator");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        ChaosConfig cfg = chaosState.current();
        Random rng = randomSupplier.get();

        // 1. Inject latency + jitter
        long delayMs = cfg.extraLatencyMs();
        if (cfg.jitterMs() > 0) {
            // Uniform jitter in [-jitterMs, +jitterMs], clamped at 0
            long delta = rng.nextLong(-cfg.jitterMs(), cfg.jitterMs() + 1);
            delayMs = Math.max(0, delayMs + delta);
        }
        if (delayMs > 0) {
            sleeper.accept(delayMs);
        }

        // 2. Inject random 500 errors
        if (cfg.errorRatePercent() > 0.0) {
            double roll = rng.nextDouble() * 100.0;
            if (roll < cfg.errorRatePercent()) {
                response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
                response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                response.getWriter().write("{\"error\":\"injected_chaos_failure\"}");
                return;
            }
        }

        filterChain.doFilter(request, response);
    }
}