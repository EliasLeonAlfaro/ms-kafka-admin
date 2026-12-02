package com.pedidos670.ms_kafka_admin.dto;

import java.time.Instant;
import java.util.Map;

public record ApiErrorResponse(

        Instant timestamp,

        int status,

        String error,

        String message,

        String path,

        Map<String, String> details

) {
}