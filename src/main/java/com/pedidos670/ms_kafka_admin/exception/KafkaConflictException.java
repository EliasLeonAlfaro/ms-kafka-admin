package com.pedidos670.ms_kafka_admin.exception;

public class KafkaConflictException
        extends RuntimeException {

    public KafkaConflictException(String message) {

        super(message);
    }
}