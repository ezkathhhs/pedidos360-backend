package com.kafka.pago.dto;
import lombok.Data;
@Data public class PeticionPagoDTO { private String clientId; private Long amount; private String transactionId; }
