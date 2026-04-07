package com.messaging.dapr.kafka.model;

import java.util.HashMap;
import java.util.Map;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.ToString;

/**
 * Immutable request for publishing a single message to Kafka via Dapr.
 *
 * <pre>{@code
 * PublishRequest request = PublishRequest.builder()
 *     .topic("order-events")
 *     .payload(orderEvent)
 *     .partitionKey("order-123")
 *     .build();
 * }</pre>
 */
@Getter
@Builder
@ToString
public class PublishRequest {

    /**
     * Dapr pubsub component name (e.g. {@code kafka-pubsub}).
     * Falls back to {@code dapr.kafka.pubsub-name} from properties when null.
     */
    private final String pubSubName;

    /** Kafka topic to publish to. Required. */
    @NonNull
    private final String topic;

    /** Message payload — any JSON-serialisable object. Required. */
    @NonNull
    private final Object payload;

    /**
     * Optional Kafka partition key — forwarded as Dapr metadata {@code partitionKey}
     * to guarantee ordered delivery within a partition.
     */
    private final String partitionKey;

    /** Additional Dapr / Kafka metadata headers. */
    @Builder.Default
    private final Map<String, String> metadata = new HashMap<>();

    /** Shortcut — topic + payload only. */
    public static PublishRequest of(@NonNull String topic, @NonNull Object payload) {
        return PublishRequest.builder().topic(topic).payload(payload).build();
    }

    /** Shortcut — topic + payload + partitionKey. */
    public static PublishRequest of(@NonNull String topic, @NonNull Object payload,
                                    @NonNull String partitionKey) {
        return PublishRequest.builder()
                .topic(topic).payload(payload).partitionKey(partitionKey).build();
    }
}
