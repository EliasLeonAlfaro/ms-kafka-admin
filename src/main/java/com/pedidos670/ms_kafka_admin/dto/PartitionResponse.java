package com.pedidos670.ms_kafka_admin.dto;

import java.util.List;

public record PartitionResponse(

        int partition,

        Integer leader,

        List<Integer> replicas,

        List<Integer> inSyncReplicas

) {
}