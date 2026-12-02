package com.pedidos670.ms_kafka_admin.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaAdminConfig {

    @Bean(destroyMethod = "close")
    public AdminClient kafkaAdminClient(

            @Value("${spring.kafka.bootstrap-servers}")
            String bootstrapServers,

            @Value("${app.kafka.admin.timeout-ms:10000}")
            int timeoutMs

    ) {

        Map<String, Object> propiedades = new HashMap<>();

        propiedades.put(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        propiedades.put(
                AdminClientConfig.CLIENT_ID_CONFIG,
                "ms-kafka-admin"
        );

        propiedades.put(
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                timeoutMs
        );

        propiedades.put(
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                timeoutMs
        );

        return AdminClient.create(propiedades);
    }
}