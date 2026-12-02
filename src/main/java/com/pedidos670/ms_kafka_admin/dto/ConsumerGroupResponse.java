package com.pedidos670.ms_kafka_admin.dto;

import java.util.List;

public record ConsumerGroupResponse(

        String groupId,

        String state,

        int members,

        Integer coordinatorId,

        Long totalLag,

        List<ConsumerGroupOffsetResponse> offsets

) {
}