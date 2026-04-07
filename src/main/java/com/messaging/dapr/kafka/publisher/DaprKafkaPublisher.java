package com.messaging.dapr.kafka.publisher;

import com.messaging.dapr.kafka.config.DaprKafkaProperties;
import com.messaging.dapr.kafka.exception.KafkaPublishException;
import com.messaging.dapr.kafka.model.PublishRequest;
import com.messaging.dapr.kafka.model.PublishResult;
import io.dapr.client.DaprClient;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Dapr-backed {@link KafkaPublisher} implementation.
 *
 * <p>Delegates all pub/sub operations to the Dapr sidecar — the application stays fully
 * decoupled from Kafka internals.
 */
@Slf4j
@RequiredArgsConstructor
public class DaprKafkaPublisher implements KafkaPublisher {

    private static final String PARTITION_KEY_METADATA = "partitionKey";

    private final DaprClient daprClient;
    private final DaprKafkaProperties properties;

    @Override
    public Mono<PublishResult> publish(PublishRequest request) {
        String pubSubName = resolvePubSubName(request);
        Map<String, String> metadata = buildMetadata(request);

        log.debug("[DaprKafkaPublisher] publish → pubsub={} topic={} partitionKey={}",
                pubSubName, request.getTopic(), request.getPartitionKey());

        return daprClient
                .publishEvent(pubSubName, request.getTopic(), request.getPayload(), metadata)
                .then(Mono.fromSupplier(() -> {
                    log.info("[DaprKafkaPublisher] ✅ Published → topic={}", request.getTopic());
                    return PublishResult.success(pubSubName, request.getTopic(), request.getPartitionKey());
                }))
                .onErrorResume(ex -> {
                    String msg = String.format("Failed to publish to pubsub=%s topic=%s : %s",
                            pubSubName, request.getTopic(), ex.getMessage());
                    log.error("[DaprKafkaPublisher] ❌ {}", msg, ex);
                    return Mono.just(PublishResult.failure(pubSubName, request.getTopic(), msg));
                });
    }

    @Override
    public Flux<PublishResult> publishBulk(List<PublishRequest> requests) {
        log.info("[DaprKafkaPublisher] publishBulk → count={}", requests.size());
        return Flux.fromIterable(requests).flatMapSequential(this::publish);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private String resolvePubSubName(PublishRequest request) {
        if (request.getPubSubName() != null && !request.getPubSubName().isBlank()) {
            return request.getPubSubName();
        }
        String configured = properties.getPubsubName();
        if (configured == null || configured.isBlank()) {
            throw new KafkaPublishException(
                    "pubSubName not set. Configure dapr.kafka.pubsub-name in application.yml "
                    + "or set it on the PublishRequest.");
        }
        return configured;
    }

    private Map<String, String> buildMetadata(PublishRequest request) {
        Map<String, String> metadata = new HashMap<>(request.getMetadata());
        if (request.getPartitionKey() != null && !request.getPartitionKey().isBlank()) {
            metadata.put(PARTITION_KEY_METADATA, request.getPartitionKey());
        }
        return metadata;
    }
}
