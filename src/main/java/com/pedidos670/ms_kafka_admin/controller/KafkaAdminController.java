package com.pedidos670.ms_kafka_admin.controller;

import com.pedidos670.ms_kafka_admin.dto.*;
import com.pedidos670.ms_kafka_admin.service.KafkaAdminService;

import jakarta.validation.Valid;

import lombok.RequiredArgsConstructor;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.List;

@RestController
@RequestMapping("/api/kafka-admin")
@RequiredArgsConstructor
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    // CLUSTER

    @GetMapping("/cluster")
    public ResponseEntity<ClusterResponse>
    obtenerCluster() {

        return ResponseEntity.ok(
                kafkaAdminService.obtenerCluster()
        );
    }

    // TOPICS

    @GetMapping("/topics")
    public ResponseEntity<List<String>>
    listarTopics() {

        return ResponseEntity.ok(
                kafkaAdminService.listarTopics()
        );
    }

    @PostMapping("/topics")
    public ResponseEntity<Void> crearTopic(

            @Valid
            @RequestBody
            CreateTopicRequest request

    ) {

        kafkaAdminService.crearTopic(request);

        return ResponseEntity.created(
                URI.create(
                        "/api/kafka-admin/topics/"
                                + request.name()
                )
        ).build();
    }

    @GetMapping("/topics/{name}")
    public ResponseEntity<TopicResponse> obtenerTopic(

            @PathVariable String name

    ) {

        return ResponseEntity.ok(
                kafkaAdminService.obtenerTopic(name)
        );
    }

    @PatchMapping("/topics/{name}/partitions")
    public ResponseEntity<Void> actualizarParticiones(

            @PathVariable String name,

            @Valid
            @RequestBody
            UpdatePartitionsRequest request

    ) {

        kafkaAdminService.actualizarParticiones(
                name,
                request
        );

        return ResponseEntity.ok().build();
    }

    @PatchMapping("/topics/{name}/config")
    public ResponseEntity<Void> actualizarConfiguracion(

            @PathVariable String name,

            @Valid
            @RequestBody
            UpdateTopicConfigRequest request

    ) {

        kafkaAdminService.actualizarConfiguracion(
                name,
                request
        );

        return ResponseEntity.ok().build();
    }

    @DeleteMapping("/topics/{name}")
    public ResponseEntity<Void> eliminarTopic(

            @PathVariable String name

    ) {

        kafkaAdminService.eliminarTopic(name);

        return ResponseEntity.noContent().build();
    }

    // CONSUMER GROUPS

    @GetMapping("/consumer-groups")
    public ResponseEntity<List<String>>
    listarConsumerGroups() {

        return ResponseEntity.ok(
                kafkaAdminService.listarConsumerGroups()
        );
    }

    @GetMapping("/consumer-groups/{groupId}")
    public ResponseEntity<ConsumerGroupResponse>
    obtenerConsumerGroup(

            @PathVariable String groupId

    ) {

        return ResponseEntity.ok(
                kafkaAdminService.obtenerConsumerGroup(
                        groupId
                )
        );
    }
}