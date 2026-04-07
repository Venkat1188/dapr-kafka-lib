package com.messaging.dapr.kafka.model;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

/** Result of a Kafka publish operation via Dapr. */
@Getter
@Builder
@ToString
public class PublishResult {

    private final boolean success;
    private final String pubSubName;
    private final String topic;
    private final String partitionKey;
    private final String errorMessage;

    public static PublishResult success(String pubSubName, String topic, String partitionKey) {
        return PublishResult.builder()
                .success(true).pubSubName(pubSubName).topic(topic).partitionKey(partitionKey)
                .build();
    }

    public static PublishResult failure(String pubSubName, String topic, String errorMessage) {
        return PublishResult.builder()
                .success(false).pubSubName(pubSubName).topic(topic).errorMessage(errorMessage)
                .build();
    }
}
