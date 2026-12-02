package com.pedidos670.ms_kafka_admin.service;

import com.pedidos670.ms_kafka_admin.dto.*;
import com.pedidos670.ms_kafka_admin.exception.*;

import lombok.extern.slf4j.Slf4j;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;

import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
public class KafkaAdminService {

    private final AdminClient adminClient;

    private final long timeoutMs;

    private final Set<String> protectedTopics;

    public KafkaAdminService(
            AdminClient adminClient,
            Environment environment
    ) {

        this.adminClient = adminClient;

        this.timeoutMs = environment.getProperty(
                "app.kafka.admin.timeout-ms",
                Long.class,
                10000L
        );

        Set<String> topics = new HashSet<>(
                List.of(
                        "pedidos.analytics.v1",
                        "catalogo.analytics.v1"
                )
        );

        topics.addAll(
                Binder.get(environment)
                        .bind(
                                "app.kafka.admin.protected-topics",
                                Bindable.listOf(String.class)
                        )
                        .orElse(List.of())
        );

        this.protectedTopics = Set.copyOf(topics);
    }

    // ======================================
    // INFORMACION DEL CLUSTER
    // ======================================

    public ClusterResponse obtenerCluster() {

        DescribeClusterResult resultado =
                adminClient.describeCluster();

        Collection<Node> nodes =
                esperar(
                        resultado.nodes(),
                        "consultar brokers"
                );

        Node controller =
                esperar(
                        resultado.controller(),
                        "consultar controlador"
                );

        String clusterId =
                esperar(
                        resultado.clusterId(),
                        "consultar identificador del cluster"
                );

        List<ClusterResponse.BrokerResponse> brokers =
                nodes.stream()
                        .sorted(
                                Comparator.comparingInt(Node::id)
                        )
                        .map(node ->
                                new ClusterResponse.BrokerResponse(
                                        node.id(),
                                        node.host(),
                                        node.port(),
                                        node.rack()
                                )
                        )
                        .toList();

        return new ClusterResponse(
                clusterId,
                controller == null || controller.id() < 0
                        ? null
                        : controller.id(),
                brokers.size(),
                brokers
        );
    }

    // ======================================
    // LISTAR TOPICS
    // ======================================

    public List<String> listarTopics() {

        Set<String> topics = esperar(
                adminClient.listTopics(
                        new ListTopicsOptions()
                                .listInternal(false)
                ).names(),
                "listar topics"
        );

        return topics.stream()
                .sorted()
                .toList();
    }

    // ======================================
    // CREAR TOPIC
    // ======================================

    public void crearTopic(CreateTopicRequest request) {

        validarNombre(request.name());

        validarTopicModificable(request.name());

        int brokersDisponibles = esperar(
                adminClient.describeCluster().nodes(),
                "consultar brokers disponibles"
        ).size();

        if (request.replicationFactor()
                > brokersDisponibles) {

            throw new IllegalArgumentException(
                    "El factor de replicacion supera "
                            + "la cantidad de brokers disponibles"
            );
        }

        Map<String, String> configs =
                new HashMap<>();

        configs.put(
                TopicConfig.RETENTION_MS_CONFIG,
                String.valueOf(
                        request.retentionMs() != null
                                ? request.retentionMs()
                                : 604800000L
                )
        );

        configs.put(
                TopicConfig.CLEANUP_POLICY_CONFIG,
                request.cleanupPolicy() != null
                        ? request.cleanupPolicy()
                        : "delete"
        );

        configs.put(
                TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                String.valueOf(
                        Math.min(
                                2,
                                request.replicationFactor()
                        )
                )
        );

        NewTopic topic = new NewTopic(
                request.name(),
                request.partitions(),
                request.replicationFactor().shortValue()
        ).configs(configs);

        esperar(
                adminClient.createTopics(
                        List.of(topic)
                ).all(),
                "crear topic " + request.name()
        );

        log.info(
                "Topic creado | name={} | partitions={} | replicationFactor={}",
                request.name(),
                request.partitions(),
                request.replicationFactor()
        );
    }

    // ======================================
    // DESCRIBIR TOPIC
    // ======================================

    public TopicResponse obtenerTopic(String name) {

        validarNombre(name);

        TopicDescription description =
                describirTopic(name);

        ConfigResource recurso = new ConfigResource(
                ConfigResource.Type.TOPIC,
                name
        );

        Config config = esperar(
                adminClient.describeConfigs(
                        List.of(recurso)
                ).all(),
                "consultar configuracion de " + name
        ).get(recurso);

        Map<String, String> configuraciones =
                new TreeMap<>();

        List<String> propiedades = List.of(
                TopicConfig.RETENTION_MS_CONFIG,
                TopicConfig.RETENTION_BYTES_CONFIG,
                TopicConfig.CLEANUP_POLICY_CONFIG,
                TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                TopicConfig.SEGMENT_BYTES_CONFIG
        );

        for (String propiedad : propiedades) {

            ConfigEntry entry = config.get(propiedad);

            if (entry != null) {

                configuraciones.put(
                        propiedad,
                        entry.value()
                );
            }
        }

        List<PartitionResponse> partitions =
                description.partitions()
                        .stream()
                        .map(partition ->
                                new PartitionResponse(
                                        partition.partition(),

                                        partition.leader() == null
                                                || partition.leader().id() < 0
                                                ? null
                                                : partition.leader().id(),

                                        partition.replicas()
                                                .stream()
                                                .map(Node::id)
                                                .toList(),

                                        partition.isr()
                                                .stream()
                                                .map(Node::id)
                                                .toList()
                                )
                        )
                        .toList();

        int replicationFactor =
                partitions.stream()
                        .mapToInt(
                                partition ->
                                        partition.replicas().size()
                        )
                        .min()
                        .orElse(0);

        return new TopicResponse(
                name,
                partitions.size(),
                replicationFactor,
                description.isInternal(),
                esTopicProtegido(name),
                configuraciones,
                partitions
        );
    }

    // ======================================
    // AUMENTAR PARTICIONES
    // ======================================

    public void actualizarParticiones(

            String name,

            UpdatePartitionsRequest request

    ) {

        validarNombre(name);

        validarTopicModificable(name);

        TopicDescription description =
                describirTopic(name);

        int particionesActuales =
                description.partitions().size();

        if (request.partitions() <= particionesActuales) {

            throw new IllegalArgumentException(
                    "La nueva cantidad de particiones debe "
                            + "ser superior a la actual: "
                            + particionesActuales
            );
        }

        esperar(
                adminClient.createPartitions(
                        Map.of(
                                name,
                                NewPartitions.increaseTo(
                                        request.partitions()
                                )
                        )
                ).all(),
                "aumentar particiones de " + name
        );

        log.info(
                "Particiones actualizadas | topic={} | anteriores={} | nuevas={}",
                name,
                particionesActuales,
                request.partitions()
        );
    }

    // ======================================
    // ACTUALIZAR CONFIGURACIONES
    // ======================================

    public void actualizarConfiguracion(

            String name,

            UpdateTopicConfigRequest request

    ) {

        validarNombre(name);

        validarTopicModificable(name);

        describirTopic(name);

        ConfigResource recurso = new ConfigResource(
                ConfigResource.Type.TOPIC,
                name
        );

        Collection<AlterConfigOp> operaciones =
                new ArrayList<>();

        if (request.retentionMs() != null) {

            operaciones.add(
                    new AlterConfigOp(
                            new ConfigEntry(
                                    TopicConfig.RETENTION_MS_CONFIG,
                                    request.retentionMs().toString()
                            ),
                            AlterConfigOp.OpType.SET
                    )
            );
        }

        if (request.cleanupPolicy() != null) {

            operaciones.add(
                    new AlterConfigOp(
                            new ConfigEntry(
                                    TopicConfig.CLEANUP_POLICY_CONFIG,
                                    request.cleanupPolicy()
                            ),
                            AlterConfigOp.OpType.SET
                    )
            );
        }

        if (operaciones.isEmpty()) {

            throw new IllegalArgumentException(
                    "Debe proporcionar al menos una configuracion"
            );
        }

        esperar(
                adminClient.incrementalAlterConfigs(
                        Map.of(
                                recurso,
                                operaciones
                        )
                ).all(),
                "actualizar configuracion de " + name
        );

        log.info(
                "Configuracion Kafka actualizada | topic={}",
                name
        );
    }

    // ======================================
    // ELIMINAR TOPIC
    // ======================================

    public void eliminarTopic(String name) {

        validarNombre(name);

        validarTopicModificable(name);

        describirTopic(name);

        esperar(
                adminClient.deleteTopics(
                        List.of(name)
                ).all(),
                "eliminar topic " + name
        );

        log.info(
                "Topic eliminado | name={}",
                name
        );
    }

    // ======================================
    // LISTAR CONSUMER GROUPS
    // ======================================

    public List<String> listarConsumerGroups() {

        Collection<ConsumerGroupListing> grupos =
                esperar(
                        adminClient.listConsumerGroups().all(),
                        "listar consumer groups"
                );

        return grupos.stream()
                .map(ConsumerGroupListing::groupId)
                .sorted()
                .toList();
    }

    // ======================================
    // CONSULTAR OFFSETS Y LAG
    // ======================================

    public ConsumerGroupResponse obtenerConsumerGroup(
            String groupId
    ) {

        if (groupId == null || groupId.isBlank()) {

            throw new IllegalArgumentException(
                    "El groupId es obligatorio"
            );
        }

        ConsumerGroupDescription grupo =
                esperar(
                        adminClient.describeConsumerGroups(
                                List.of(groupId)
                        ).all(),
                        "describir consumer group " + groupId
                ).get(groupId);

        Map<TopicPartition, OffsetAndMetadata> offsets =
                esperar(
                        adminClient.listConsumerGroupOffsets(
                                groupId
                        ).partitionsToOffsetAndMetadata(),
                        "consultar offsets de " + groupId
                );

        Set<TopicPartition> particiones =
                new HashSet<>(offsets.keySet());

        grupo.members()
                .forEach(member ->
                        particiones.addAll(
                                member.assignment()
                                        .topicPartitions()
                        )
                );

        Map<TopicPartition, OffsetSpec> solicitud =
                new HashMap<>();

        particiones.forEach(particion ->
                solicitud.put(
                        particion,
                        OffsetSpec.latest()
                )
        );

        Map<TopicPartition,
                ListOffsetsResult.ListOffsetsResultInfo>
                offsetsFinales = solicitud.isEmpty()
                ? Map.of()
                : esperar(
                adminClient.listOffsets(
                        solicitud
                ).all(),
                "consultar offsets finales"
        );

        List<ConsumerGroupOffsetResponse> detalles =
                new ArrayList<>();

        long totalLag = 0;

        boolean lagCompleto =
                !particiones.isEmpty();

        for (TopicPartition particion : particiones) {

            OffsetAndMetadata confirmado =
                    offsets.get(particion);

            Long currentOffset =
                    confirmado == null
                            ? null
                            : confirmado.offset();

            long logEndOffset =
                    offsetsFinales.get(particion)
                            .offset();

            Long lag = currentOffset == null
                    ? null
                    : Math.max(
                    0L,
                    logEndOffset - currentOffset
            );

            if (lag != null) {

                totalLag += lag;

            } else {

                lagCompleto = false;
            }

            detalles.add(
                    new ConsumerGroupOffsetResponse(
                            particion.topic(),
                            particion.partition(),
                            currentOffset,
                            logEndOffset,
                            lag
                    )
            );
        }

        detalles.sort(
                Comparator.comparing(
                        ConsumerGroupOffsetResponse::topic
                ).thenComparingInt(
                        ConsumerGroupOffsetResponse::partition
                )
        );

        Node coordinador = grupo.coordinator();

        return new ConsumerGroupResponse(
                groupId,

                grupo.state().toString(),

                grupo.members().size(),

                coordinador == null
                        || coordinador.id() < 0
                        ? null
                        : coordinador.id(),

                lagCompleto ? totalLag : null,

                detalles
        );
    }

    // ======================================
    // METODOS PRIVADOS
    // ======================================

    private TopicDescription describirTopic(
            String name
    ) {

        return esperar(
                adminClient.describeTopics(
                        List.of(name)
                ).allTopicNames(),
                "describir topic " + name
        ).get(name);
    }

    private boolean esTopicProtegido(
            String name
    ) {

        return name.startsWith("__")
                || protectedTopics.contains(name);
    }

    private void validarTopicModificable(
            String name
    ) {

        if (esTopicProtegido(name)) {

            throw new KafkaConflictException(
                    "No se permite modificar "
                            + "ni eliminar el topic protegido: "
                            + name
            );
        }
    }

    private void validarNombre(String name) {

        if (
                name == null
                        || !name.matches(
                        "[a-zA-Z0-9._-]{1,249}"
                )
                        || ".".equals(name)
                        || "..".equals(name)
        ) {

            throw new IllegalArgumentException(
                    "Nombre de topic invalido"
            );
        }
    }

    private <T> T esperar(

            KafkaFuture<T> future,

            String operacion

    ) {

        try {

            return future.get(
                    timeoutMs,
                    TimeUnit.MILLISECONDS
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new KafkaOperationException(
                    "Operacion Kafka interrumpida",
                    exception
            );

        } catch (TimeoutException exception) {

            throw new KafkaOperationException(
                    "Tiempo de espera agotado al "
                            + operacion,
                    exception
            );

        } catch (ExecutionException exception) {

            Throwable cause =
                    exception.getCause();

            if (cause instanceof TopicExistsException) {

                throw new KafkaConflictException(
                        "El topic ya existe"
                );
            }

            if (
                    cause instanceof UnknownTopicOrPartitionException
                            || cause instanceof GroupIdNotFoundException
            ) {

                throw new KafkaResourceNotFoundException(
                        "Recurso Kafka no encontrado al "
                                + operacion
                );
            }

            if (
                    cause instanceof InvalidTopicException
                            || cause instanceof InvalidPartitionsException
                            || cause instanceof InvalidReplicationFactorException
                            || cause instanceof InvalidConfigurationException
            ) {

                throw new IllegalArgumentException(
                        "Configuracion Kafka invalida al "
                                + operacion
                );
            }

            throw new KafkaOperationException(
                    "Error Kafka al " + operacion,
                    cause
            );
        }
    }
}