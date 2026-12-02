package com.pedidos670.ms_kafka_admin.dto;

import java.util.List;
import java.util.Map;

public record TopicResponse(

        String name,

        int partitions,

        int replicationFactor,

        boolean internal,

        boolean protectedTopic,

        Map<String, String> configs,

        List<PartitionResponse> partitionDetails

) {
}