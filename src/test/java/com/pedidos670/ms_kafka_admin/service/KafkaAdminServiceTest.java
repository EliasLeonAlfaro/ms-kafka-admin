package com.pedidos670.ms_kafka_admin.service;

import com.pedidos670.ms_kafka_admin.dto.CreateTopicRequest;
import com.pedidos670.ms_kafka_admin.dto.UpdatePartitionsRequest;
import com.pedidos670.ms_kafka_admin.dto.UpdateTopicConfigRequest;

import com.pedidos670.ms_kafka_admin.exception.KafkaConflictException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;

import org.apache.kafka.common.KafkaFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.mock.env.MockEnvironment;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class KafkaAdminServiceTest {

    private AdminClient adminClient;

    private KafkaAdminService kafkaAdminService;

    @BeforeEach
    void setUp() {

        adminClient = mock(AdminClient.class);

        MockEnvironment environment =
                new MockEnvironment();

        kafkaAdminService =
                new KafkaAdminService(
                        adminClient,
                        environment
                );
    }

    @Test
    void debeProtegerTopicDePedidos() {

        assertThrows(
                KafkaConflictException.class,
                () -> kafkaAdminService.eliminarTopic(
                        "pedidos.analytics.v1"
                )
        );

        verifyNoInteractions(adminClient);
    }

    @Test
    void debeProtegerTopicDeCatalogo() {

        assertThrows(
                KafkaConflictException.class,
                () -> kafkaAdminService.eliminarTopic(
                        "catalogo.analytics.v1"
                )
        );

        verifyNoInteractions(adminClient);
    }

    @Test
    void noDebeModificarTopicProtegido() {

        assertThrows(
                KafkaConflictException.class,
                () -> kafkaAdminService.actualizarConfiguracion(
                        "pedidos.analytics.v1",
                        new UpdateTopicConfigRequest(
                                86400000L,
                                "delete"
                        )
                )
        );

        verifyNoInteractions(adminClient);
    }

    @Test
    void noDebeAumentarParticionesDeTopicProtegido() {

        assertThrows(
                KafkaConflictException.class,
                () -> kafkaAdminService.actualizarParticiones(
                        "catalogo.analytics.v1",
                        new UpdatePartitionsRequest(6)
                )
        );

        verifyNoInteractions(adminClient);
    }

    @Test
    void debeProtegerTopicsInternos() {

        assertThrows(
                KafkaConflictException.class,
                () -> kafkaAdminService.eliminarTopic(
                        "__consumer_offsets"
                )
        );

        verifyNoInteractions(adminClient);
    }

    @Test
    void debeRechazarNombreInvalido() {

        assertThrows(
                IllegalArgumentException.class,
                () -> kafkaAdminService.crearTopic(
                        new CreateTopicRequest(
                                "topic con espacios",
                                3,
                                3,
                                86400000L,
                                "delete"
                        )
                )
        );

        verifyNoInteractions(adminClient);
    }

    @Test
    void debeListarTopicsOrdenados() {

        ListTopicsResult resultado =
                mock(ListTopicsResult.class);

        when(
                adminClient.listTopics(
                        any(ListTopicsOptions.class)
                )
        ).thenReturn(resultado);

        when(resultado.names())
                .thenReturn(
                        KafkaFuture.completedFuture(
                                Set.of(
                                        "pedidos.analytics.v1",
                                        "catalogo.analytics.v1"
                                )
                        )
                );

        assertEquals(
                List.of(
                        "catalogo.analytics.v1",
                        "pedidos.analytics.v1"
                ),
                kafkaAdminService.listarTopics()
        );
    }
}