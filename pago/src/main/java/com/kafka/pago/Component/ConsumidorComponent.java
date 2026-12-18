package com.kafka.pago.Component;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import com.kafka.pago.Model.EstadoPagoCliente;
import com.kafka.pago.Repository.EstadoPagoClienteRepositorio;
import com.kafka.pago.dto.IntentoPagoDTO;
import jakarta.transaction.Transactional;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

@Slf4j @Component
public class ConsumidorComponent {
    @Autowired private EstadoPagoClienteRepositorio estadoRepositorio;
    private final DynamoDbClient dynamoDb = DynamoDbClient.builder().region(Region.US_EAST_1).build();

    @KafkaListener(topics = "payment-attempts", groupId = "payment-velocity-group")
    @Transactional
    public void consumirIntentoPago(IntentoPagoDTO evento) {
        if (evento == null || evento.getIdCliente() == null) return;
        LocalDateTime ahora = LocalDateTime.now();
        EstadoPagoCliente estado = estadoRepositorio.findById(evento.getIdCliente()).orElseGet(() -> {
            EstadoPagoCliente n = new EstadoPagoCliente();
            n.setIdCliente(evento.getIdCliente()); n.setCantidadIntentos(0); n.setBloqueado(false); return n;
        });
        if (estado.isBloqueado() && estado.getBloqueadoHasta() != null) {
            if (ahora.isBefore(estado.getBloqueadoHasta())) return;
            estado.setBloqueado(false); estado.setCantidadIntentos(0); estado.setBloqueadoHasta(null);
        }
        if (estado.getActualizadoEn() != null && java.time.Duration.between(estado.getActualizadoEn(), ahora).getSeconds() > 10)
            estado.setCantidadIntentos(0);
        estado.setCantidadIntentos(estado.getCantidadIntentos() + 1);
        estado.setActualizadoEn(ahora);
        if (estado.getCantidadIntentos() >= 3) {
            estado.setBloqueado(true);
            estado.setBloqueadoHasta(ahora.plusMinutes(30));
            log.error("FRAUDE KAFKA! Bloqueado: {}", evento.getIdCliente());
            registrarAlerta(evento.getIdCliente());
        }
        estadoRepositorio.save(estado);
    }

    private void registrarAlerta(String idCliente) {
        try {
            dynamoDb.putItem(PutItemRequest.builder().tableName("UserInteractions").item(Map.of(
                "userId", AttributeValue.builder().s(idCliente).build(),
                "timestamp", AttributeValue.builder().s(Instant.now().toString()).build(),
                "tipo", AttributeValue.builder().s("ALERTA_FRAUDE").build(),
                "juego", AttributeValue.builder().s("Tarjeta: " + idCliente).build(),
                "detalle", AttributeValue.builder().s("Pago bloqueado - Error 429").build()
            )).build());
        } catch (Exception e) { log.error("Error DynamoDB: {}", e.getMessage()); }
    }
}
