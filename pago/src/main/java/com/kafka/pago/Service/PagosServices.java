package com.kafka.pago.Service;
import lombok.RequiredArgsConstructor; import lombok.extern.slf4j.Slf4j; import org.springframework.kafka.core.KafkaTemplate; import org.springframework.stereotype.Service; import org.springframework.transaction.annotation.Transactional; import com.kafka.pago.Model.EstadoPagoCliente; import com.kafka.pago.Repository.EstadoPagoClienteRepositorio; import com.kafka.pago.dto.IntentoPagoDTO; import com.kafka.pago.dto.TransaccionRespuestaDTO; import cl.transbank.common.IntegrationApiKeys; import cl.transbank.webpay.webpayplus.WebpayPlus; import java.time.LocalDateTime;
@Slf4j @Service @RequiredArgsConstructor public class PagosServices {
    private final KafkaTemplate<String, IntentoPagoDTO> kafkaTemplate; private final EstadoPagoClienteRepositorio estadoRepositorio; private static final String TOPIC_NOMBRE = "payment-attempts";
    public boolean verificarSiUsuarioEstaBloqueado(String idCliente) {
        EstadoPagoCliente estado = estadoRepositorio.findById(idCliente).orElse(null);
        if (estado == null || !estado.isBloqueado()) return false;
        if (estado.getBloqueadoHasta() != null && LocalDateTime.now().isAfter(estado.getBloqueadoHasta())) {
            estado.setBloqueado(false); estado.setCantidadIntentos(0); estado.setBloqueadoHasta(null); estado.setActualizadoEn(LocalDateTime.now()); estadoRepositorio.save(estado); return false;
        } return true;
    }
    public TransaccionRespuestaDTO iniciarTransaccionWebpay(String buyOrder, String sessionId, double amount, String returnUrl) {
        try {
            WebpayPlus.Transaction tx = WebpayPlus.Transaction.buildForIntegration("597055555532", IntegrationApiKeys.WEBPAY);
            var response = tx.create(buyOrder, sessionId, amount, returnUrl);
            return new TransaccionRespuestaDTO(response.getToken(), response.getUrl());
        } catch (Exception e) { throw new RuntimeException("Error Webpay"); }
    }
    public void producirIntentoPago(String idCliente, Long monto, String idTransaccion) {
        kafkaTemplate.send(TOPIC_NOMBRE, idCliente, new IntentoPagoDTO(idCliente, monto, idTransaccion, LocalDateTime.now()));
    }
    @Transactional public void gestionarResultadoCallbackPago(String idCliente, boolean esExitoso) {
        EstadoPagoCliente estado = estadoRepositorio.findById(idCliente).orElse(null);
        if (estado != null) { estado.setCantidadIntentos(0); estado.setBloqueado(false); estado.setBloqueadoHasta(null); estadoRepositorio.save(estado); }
    }
}
