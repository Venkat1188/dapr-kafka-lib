package com.messaging.dapr.kafka.config;

import com.messaging.dapr.kafka.publisher.DaprKafkaPublisher;
import com.messaging.dapr.kafka.publisher.KafkaPublisher;
import io.dapr.client.DaprClient;
import io.dapr.client.DaprClientBuilder;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot auto-configuration for the Dapr Kafka publisher.
 *
 * <p>Activated automatically when the library jar is on the classpath.
 * Disable with {@code dapr.kafka.enabled=false}.
 */
@AutoConfiguration
@EnableConfigurationProperties(DaprKafkaProperties.class)
@ConditionalOnProperty(prefix = "dapr.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DaprKafkaAutoConfiguration {

    /** Registers a {@link DaprClient} — skipped if the app already provides one. */
    @Bean
    @ConditionalOnMissingBean(DaprClient.class)
    public DaprClient daprClient() {
        return new DaprClientBuilder().build();
    }

    /** Registers {@link DaprKafkaPublisher} — skipped if the app overrides {@link KafkaPublisher}. */
    @Bean
    @ConditionalOnMissingBean(KafkaPublisher.class)
    public KafkaPublisher kafkaPublisher(DaprClient daprClient, DaprKafkaProperties properties) {
        return new DaprKafkaPublisher(daprClient, properties);
    }
}
