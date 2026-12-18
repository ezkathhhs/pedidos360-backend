package com.kafka.recomendaciones.Component;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import com.kafka.recomendaciones.DTO.InteractionRequestsDTO;
import com.kafka.recomendaciones.Model.Interacciones;
import com.kafka.recomendaciones.Repository.InteraccionesRepository;
import com.kafka.recomendaciones.Service.RecomendacionesService;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@Component
public class InteraccionComponent {
    private final InteraccionesRepository interaccionesRepository;
    private final RecomendacionesService recomendacionesService;
    private final RestTemplate restTemplate;
    private final DynamoDbClient dynamoDb = DynamoDbClient.builder().region(Region.US_EAST_1).build();

    @Value("${recommendation.python.url}")
    private String pythonFastApiUrl;

    public InteraccionComponent(InteraccionesRepository interaccionesRepository,
                                RecomendacionesService recomendacionesService,
                                RestTemplate restTemplate) {
        this.interaccionesRepository = interaccionesRepository;
        this.recomendacionesService = recomendacionesService;
        this.restTemplate = restTemplate;
    }

    @KafkaListener(topics = "interacciones-user", groupId = "recommendation-consumer-group")
    public void consumirInteraccion(InteractionRequestsDTO dto) {
        if (dto == null || dto.getClientId() == null || dto.getAction() == null) {
            System.err.println("[WARN] Payload inválido recibido en Kafka, omitiendo.");
            return;
        }

        System.out.println("Procesando evento de Kafka para usuario: " + dto.getClientId() + " | Item: " + dto.getItemId());

        int weight = switch (dto.getAction().toLowerCase()) {
            case "purchase" -> 5;
            case "cart"     -> 2;
            default         -> 1;
        };

        Interacciones eventoSql = new Interacciones(
                dto.getClientId(),
                dto.getItemId(),
                dto.getAction(),
                weight,
                dto.getCategory(),
                dto.getProductType()
        );

        interaccionesRepository.save(eventoSql);
        recomendacionesService.calcularYGuardarTop5(dto.getClientId());
        guardarEnDynamoDB(dto);
        enviarEventoAPython(dto, weight);

        System.out.println("Interacción procesada y sincronizada para: " + dto.getClientId());
    }

    private void guardarEnDynamoDB(InteractionRequestsDTO dto) {
        try {
            String tipo = "cart".equalsIgnoreCase(dto.getAction()) ? "AGREGAR_CARRITO"
                        : "purchase".equalsIgnoreCase(dto.getAction()) ? "COMPRA" : "CLIC_JUEGO";
            String juego = dto.getItemId() != null ? dto.getItemId() : "Producto";
            String detalle = "Acción: " + dto.getAction() + " | Usuario: " + dto.getClientId();

            dynamoDb.putItem(PutItemRequest.builder()
                    .tableName("UserInteractions")
                    .item(Map.of(
                            "userId", AttributeValue.builder().s(dto.getClientId()).build(),
                            "timestamp", AttributeValue.builder().s(Instant.now().toString()).build(),
                            "tipo", AttributeValue.builder().s(tipo).build(),
                            "juego", AttributeValue.builder().s(juego).build(),
                            "detalle", AttributeValue.builder().s(detalle).build()
                    ))
                    .build());
            System.out.println(">>> Evento guardado en DynamoDB (UserInteractions) -> Dashboard en vivo.");
        } catch (Exception e) {
            System.err.println(">>> Error guardando en DynamoDB: " + e.getMessage());
        }
    }

    private void enviarEventoAPython(InteractionRequestsDTO dto, int weight) {
        try {
            Map<String, Object> body = new HashMap<>();
            body.put("userId", dto.getClientId());
            body.put("itemId", dto.getItemId());
            body.put("action", dto.getAction());
            body.put("weight", weight);
            body.put("category", dto.getCategory() != null ? dto.getCategory() : "general");
            body.put("productType", dto.getProductType() != null ? dto.getProductType() : "standard");
            restTemplate.postForObject(pythonFastApiUrl, body, String.class);
        } catch (Exception e) {
            System.err.println(">>> Error conectando con Python: " + e.getMessage());
        }
    }
}
