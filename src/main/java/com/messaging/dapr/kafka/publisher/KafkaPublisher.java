package com.messaging.dapr.kafka.publisher;

import com.messaging.dapr.kafka.model.PublishRequest;
import com.messaging.dapr.kafka.model.PublishResult;
import java.util.List;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reactive contract for publishing messages to Kafka via the Dapr pubsub building block.
 *
 * <p>Integrates natively with Spring WebFlux — no blocking calls.
 *
 * <pre>{@code
 * // Single publish
 * kafkaPublisher
 *     .publish(PublishRequest.of("order-events", payload))
 *     .subscribe();
 *
 * // Bulk publish
 * kafkaPublisher
 *     .publishBulk(List.of(req1, req2, req3))
 *     .collectList()
 *     .subscribe();
 * }</pre>
 */
public interface KafkaPublisher {

    /**
     * Publish a single message to Kafka via Dapr.
     *
     * @param request contains topic, payload, optional partitionKey and metadata
     * @return {@link Mono} emitting {@link PublishResult} — never throws; errors are wrapped
     */
    Mono<PublishResult> publish(PublishRequest request);

    /**
     * Publish multiple messages concurrently via Dapr.
     *
     * @param requests one or more publish requests
     * @return {@link Flux} emitting one {@link PublishResult} per request, preserving order
     */
    Flux<PublishResult> publishBulk(List<PublishRequest> requests);
}
