package com.pedidos670.ms_kafka_admin.dto;

import java.util.List;

public record ClusterResponse(

        String clusterId,

        Integer controllerId,

        int brokerCount,

        List<BrokerResponse> brokers

) {

    public record BrokerResponse(

    int id,

    String host,

    int port,

    String rack

    ) {
    }
}