package com.messaging.dapr.kafka.exception;

/** Thrown when publishing a message to Kafka via Dapr fails. */
public class KafkaPublishException extends RuntimeException {

    public KafkaPublishException(String message) {
        super(message);
    }

    public KafkaPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
