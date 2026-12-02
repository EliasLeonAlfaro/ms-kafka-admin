package com.pedidos670.ms_kafka_admin.exception;

public class KafkaResourceNotFoundException
        extends RuntimeException {

    public KafkaResourceNotFoundException(String message) {

        super(message);
    }
}