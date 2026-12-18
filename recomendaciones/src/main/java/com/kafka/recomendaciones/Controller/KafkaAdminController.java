package com.kafka.recomendaciones.Controller;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/kafka-admin")
@CrossOrigin(origins = "*")
public class KafkaAdminController {

    private final AdminClient adminClient;

    public KafkaAdminController(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    @GetMapping("/topics")
    public ResponseEntity<?> listarTopicos() throws Exception {
        Set<String> topics = adminClient.listTopics().names().get();
        return ResponseEntity.ok(topics);
    }

    @PostMapping("/topics")
    public ResponseEntity<?> crearTopico(@RequestParam String nombre,
                                         @RequestParam(defaultValue = "3") int particiones,
                                         @RequestParam(defaultValue = "3") short replicas,
                                         @RequestParam(defaultValue = "604800000") String retentionMs) throws Exception {
        NewTopic nuevo = new NewTopic(nombre, particiones, replicas)
                .configs(Map.of(
                        TopicConfig.RETENTION_MS_CONFIG, retentionMs,
                        TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE
                ));
        adminClient.createTopics(List.of(nuevo)).all().get();
        return ResponseEntity.ok(Map.of("mensaje", "Tópico creado: " + nombre, "particiones", particiones, "replicas", replicas));
    }

    @PutMapping("/topics/{nombre}/retention")
    public ResponseEntity<?> actualizarRetencion(@PathVariable String nombre, @RequestParam String retentionMs) throws Exception {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        AlterConfigOp op = new AlterConfigOp(new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, retentionMs), AlterConfigOp.OpType.SET);
        adminClient.incrementalAlterConfigs(Map.of(resource, List.of(op))).all().get();
        return ResponseEntity.ok(Map.of("mensaje", "Retención actualizada para " + nombre, "retention.ms", retentionMs));
    }

    @DeleteMapping("/topics/{nombre}")
    public ResponseEntity<?> eliminarTopico(@PathVariable String nombre) throws Exception {
        adminClient.deleteTopics(List.of(nombre)).all().get();
        return ResponseEntity.ok(Map.of("mensaje", "Tópico eliminado: " + nombre));
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<?> listarConsumerGroups() throws Exception {
        List<String> groups = adminClient.listConsumerGroups().all().get()
                .stream().map(ConsumerGroupListing::groupId).collect(Collectors.toList());
        return ResponseEntity.ok(groups);
    }
}
