package com.messaging.dapr.kafka.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties bound to the {@code dapr.kafka} prefix.
 *
 * <pre>{@code
 * # application.yml
 * dapr:
 *   kafka:
 *     pubsub-name: kafka-pubsub
 *     enabled: true
 * }</pre>
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "dapr.kafka")
public class DaprKafkaProperties {

    /** Dapr component name — must match {@code metadata.name} in the Dapr component YAML. */
    private String pubsubName = "kafka-pubsub";

    /** Set to {@code false} to skip auto-configuring the publisher bean. */
    private boolean enabled = true;
}
