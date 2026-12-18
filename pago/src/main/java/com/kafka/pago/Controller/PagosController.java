package com.kafka.pago.Controller;

import com.kafka.pago.Service.PagosServices;
import com.kafka.pago.dto.PeticionPagoDTO;
import com.kafka.pago.dto.TransaccionRespuestaDTO;
import cl.transbank.common.IntegrationApiKeys;
import cl.transbank.webpay.webpayplus.WebpayPlus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/pagos")
@CrossOrigin(origins = "*")
public class PagosController {
    private static final String CALLBACK_URL = "https://8yrm3911wk.execute-api.us-east-1.amazonaws.com/api/pagos/commit";
    private static final String FRONTEND_URL = "https://gnsut8ce4c.execute-api.us-east-1.amazonaws.com/";

    @Autowired
    private PagosServices pagosServices;

    @PostMapping("/iniciar")
    public ResponseEntity<?> iniciarPago(@RequestBody PeticionPagoDTO peticion) {
        if (pagosServices.verificarSiUsuarioEstaBloqueado(peticion.getClientId())) {
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .body(Map.of("message", "Demasiados intentos detectados. Bloqueado por 30 minutos."));
        }
        pagosServices.producirIntentoPago(peticion.getClientId(), peticion.getAmount(), peticion.getTransactionId());
        try {
            TransaccionRespuestaDTO tx = pagosServices.iniciarTransaccionWebpay(
                    peticion.getTransactionId(), peticion.getClientId(), peticion.getAmount().doubleValue(), CALLBACK_URL);
            return ResponseEntity.ok(Map.of("url", tx.getUrlWebpay(), "token", tx.getToken()));
        } catch (Exception e) {
            return ResponseEntity.status(500).body(Map.of("error", "Error Webpay"));
        }
    }

    @RequestMapping(value = "/commit", method = {RequestMethod.POST, RequestMethod.GET})
    public ResponseEntity<?> confirmarPagoWebpay(
            @RequestParam(value = "token_ws", required = false) String tokenWs,
            @RequestParam(value = "TBK_ORDEN_COMPRA", required = false) String tbkOrden) {
        try {
            if (tokenWs == null || tokenWs.isBlank()) {
                String orden = tbkOrden != null ? URLEncoder.encode(tbkOrden, StandardCharsets.UTF_8) : "ANULADA";
                return ResponseEntity.status(HttpStatus.FOUND)
                        .location(URI.create(FRONTEND_URL + "?pago=anulado&order_id=" + orden)).build();
            }
            var res = WebpayPlus.Transaction.buildForIntegration("597055555532", IntegrationApiKeys.WEBPAY).commit(tokenWs);
            boolean ok = "AUTHORIZED".equals(res.getStatus());
            if (ok) pagosServices.gestionarResultadoCallbackPago(res.getSessionId(), true);
            String url = FRONTEND_URL + "?pago=" + (ok ? "ok" : "rechazado")
                    + "&order_id=" + URLEncoder.encode(String.valueOf(res.getBuyOrder()), StandardCharsets.UTF_8)
                    + "&token_ws=" + URLEncoder.encode(tokenWs, StandardCharsets.UTF_8)
                    + "&monto=" + (long) res.getAmount()
                    + "&auth_code=" + URLEncoder.encode(String.valueOf(res.getAuthorizationCode()), StandardCharsets.UTF_8);
            return ResponseEntity.status(HttpStatus.FOUND).location(URI.create(url)).build();
        } catch (Exception e) {
            String tok = tokenWs != null ? URLEncoder.encode(tokenWs, StandardCharsets.UTF_8) : "";
            return ResponseEntity.status(HttpStatus.FOUND)
                    .location(URI.create(FRONTEND_URL + "?pago=error&token_ws=" + tok)).build();
        }
    }
}
