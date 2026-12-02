package com.pedidos670.ms_kafka_admin.dto;

public record ConsumerGroupOffsetResponse(

        String topic,

        int partition,

        Long currentOffset,

        long logEndOffset,

        Long lag

) {
}