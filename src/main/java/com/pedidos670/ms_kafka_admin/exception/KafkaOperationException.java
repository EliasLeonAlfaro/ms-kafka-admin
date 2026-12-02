package com.pedidos670.ms_kafka_admin.exception;

public class KafkaOperationException
        extends RuntimeException {

    public KafkaOperationException(
            String message,
            Throwable cause
    ) {

        super(message, cause);
    }
}