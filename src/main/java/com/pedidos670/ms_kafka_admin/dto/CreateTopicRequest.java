package com.pedidos670.ms_kafka_admin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

public record CreateTopicRequest(

        @NotBlank(message = "El nombre es obligatorio")
        @Pattern(
                regexp = "[a-zA-Z0-9._-]{1,249}",
                message = "Nombre de topic invalido"
        )
        String name,

        @NotNull
        @Min(1)
        @Max(100)
        Integer partitions,

        @NotNull
        @Min(1)
        @Max(3)
        Integer replicationFactor,

        @Min(1000)
        Long retentionMs,

        @Pattern(
                regexp = "delete|compact|compact,delete|delete,compact",
                message = "Cleanup policy invalida"
        )
        String cleanupPolicy

) {
}