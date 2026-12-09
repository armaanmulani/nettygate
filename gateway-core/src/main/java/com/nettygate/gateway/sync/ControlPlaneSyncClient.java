package com.nettygate.gateway.sync;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.nettygate.common.model.ConfigSnapshot;
import com.nettygate.gateway.routing.ConfigHolder;
import com.nettygate.gateway.routing.RouteTable;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public final class ControlPlaneSyncClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ControlPlaneSyncClient.class);

    private final ConfigHolder configHolder;
    private final String controlPlaneUrl;
    private final String kafkaBootstrapServers;
    private final String kafkaTopic;
    private final long pollIntervalMs;
    private final HttpClient httpClient;
    private final ObjectMapper mapper;
    private final AtomicLong appliedVersion = new AtomicLong(0L);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread workerThread;

    public ControlPlaneSyncClient(
            ConfigHolder configHolder,
            String controlPlaneUrl,
            String kafkaBootstrapServers,
            String kafkaTopic,
            long pollIntervalMs
    ) {
        this.configHolder = configHolder;
        this.controlPlaneUrl = controlPlaneUrl;
        this.kafkaBootstrapServers = kafkaBootstrapServers;
        this.kafkaTopic = kafkaTopic;
        this.pollIntervalMs = pollIntervalMs > 0 ? pollIntervalMs : 5000L;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        this.mapper = new ObjectMapper().registerModule(new JavaTimeModule()).configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        workerThread = Thread.ofPlatform().name("nettygate-cp-sync").daemon(true).start(this::runLoop);
    }

    public boolean syncNow() {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(controlPlaneUrl + "/api/v1/config/snapshot"))
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return false;
            }
            ConfigSnapshot snapshot = mapper.readValue(resp.body(), ConfigSnapshot.class);
            if (snapshot.version() <= appliedVersion.get() || snapshot.routes().isEmpty()) {
                return false;
            }
            configHolder.swap(snapshot);
            appliedVersion.set(snapshot.version());
            log.info("Hot-swapped RouteTable from control-plane snapshot [version={}, routes={}]",
                    snapshot.version(), snapshot.routes().size());
            return true;
        } catch (Exception e) {
            log.warn("Control-plane snapshot fetch failed", e);
            return false;
        }
    }

    private void runLoop() {
        syncNow();
        if (kafkaBootstrapServers == null || kafkaBootstrapServers.isBlank()) {
            pollLoop();
            return;
        }
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "nettygate-dp-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(kafkaTopic));
            while (running.get()) {
                consumer.poll(Duration.ofMillis(pollIntervalMs));
                syncNow();
            }
        } catch (Exception e) {
            log.warn("Kafka sync loop unavailable ({}); falling back to HTTP polling", e.getMessage());
            pollLoop();
        }
    }

    private void pollLoop() {
        while (running.get()) {
            try {
                Thread.sleep(pollIntervalMs);
                syncNow();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public long appliedVersion() {
        return appliedVersion.get();
    }

    @Override
    public void close() {
        running.set(false);
        if (workerThread != null) {
            workerThread.interrupt();
        }
    }
}
