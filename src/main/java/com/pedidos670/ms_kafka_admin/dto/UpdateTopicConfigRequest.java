package com.pedidos670.ms_kafka_admin.dto;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;

public record UpdateTopicConfigRequest(

        @Min(1000)
        Long retentionMs,

        @Pattern(
                regexp = "delete|compact|compact,delete|delete,compact",
                message = "Cleanup policy invalida"
        )
        String cleanupPolicy

) {

    @AssertTrue(
            message = "Debe proporcionar al menos una configuracion"
    )
    public boolean isConfiguracionValida() {

        return retentionMs != null
                || cleanupPolicy != null;
    }
}