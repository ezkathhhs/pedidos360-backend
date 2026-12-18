package com.kafka.recomendaciones.Controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import com.kafka.recomendaciones.Model.Recomendaciones;
import com.kafka.recomendaciones.Service.RecomendacionesService;
import java.util.List;

@RestController
@RequestMapping("/api/recomendaciones")
@CrossOrigin(origins = "*")
public class RecomendacionesController {

    @Autowired
    private RecomendacionesService recomendacionesServices;

    @GetMapping
    public ResponseEntity<List<Recomendaciones>> getRecommendations(@RequestParam("userId") String userId) {
        if (userId == null || userId.trim().isEmpty()) return ResponseEntity.badRequest().build();
        return ResponseEntity.ok(recomendacionesServices.obtenerTop5(userId));
    }

    @GetMapping("/top-comprados")
    public ResponseEntity<?> getTopComprados() {
        return ResponseEntity.ok(recomendacionesServices.obtenerProductosMasComprados());
    }

    @GetMapping("/{usuarioId}")
    public ResponseEntity<List<Recomendaciones>> getRecommendationsByPath(@PathVariable("usuarioId") String usuarioId) {
        if (usuarioId == null || usuarioId.trim().isEmpty()) return ResponseEntity.badRequest().build();
        return ResponseEntity.ok(recomendacionesServices.obtenerTop5(usuarioId));
    }
}
