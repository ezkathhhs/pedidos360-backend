package com.kafka.recomendaciones.Service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.kafka.recomendaciones.Config.ProductoConfig;
import com.kafka.recomendaciones.Model.Interacciones;
import com.kafka.recomendaciones.Model.Producto;
import com.kafka.recomendaciones.Model.Recomendaciones;
import com.kafka.recomendaciones.Repository.InteraccionesRepository;
import com.kafka.recomendaciones.Repository.RecomendacionesRepository;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class RecomendacionesService {

    @Autowired private InteraccionesRepository interaccionesRepository;
    @Autowired private RecomendacionesRepository recomendacionesRepository;
    @Autowired private ProductoConfig productCatalog;

    @Transactional
    public void calcularYGuardarTop5(String userId) {
        List<Interacciones> interacciones = interaccionesRepository.findByUserId(userId);
        if (interacciones.isEmpty()) return;

        Map<String, Double> itemScores = new HashMap<>();
        for (Interacciones inter : interacciones) {
            itemScores.put(inter.getItemId(), itemScores.getOrDefault(inter.getItemId(), 0.0) + inter.getWeight());
        }

        var top5Entries = itemScores.entrySet().stream()
            .sorted(Map.Entry.<String, Double>comparingByValue(Comparator.reverseOrder()))
            .limit(5)
            .collect(Collectors.toList());

        recomendacionesRepository.deleteByUserId(userId);

        List<Recomendaciones> nuevas = new ArrayList<>();
        int rank = 1;
        for (Map.Entry<String, Double> entry : top5Entries) {
            Producto prod = productCatalog.buscarPorId(entry.getKey()).orElse(null);
            String cat = prod != null ? prod.getCategoria() : "general";
            String tipo = prod != null ? prod.getProductType() : "standard";
            nuevas.add(new Recomendaciones(userId, entry.getKey(), entry.getValue(), rank++, cat, tipo));
        }
        recomendacionesRepository.saveAll(nuevas);
    }

    public List<Recomendaciones> obtenerTop5(String userId) {
        return recomendacionesRepository.findByUserIdOrderByRankPositionAsc(userId);
    }

    public List<?> obtenerProductosMasComprados() {
        List<Interacciones> todas = interaccionesRepository.findAll();
        Map<String, Double> puntos = new HashMap<>();
        Map<String, Integer> compras = new HashMap<>();
        for (Interacciones inter : todas) {
            String item = inter.getItemId();
            if (item == null || item.startsWith("Compra ORD-")) continue;
            puntos.put(item, puntos.getOrDefault(item, 0.0) + inter.getWeight());
            if ("purchase".equalsIgnoreCase(inter.getAction())) {
                compras.put(item, compras.getOrDefault(item, 0) + 1);
            }
        }
        return puntos.entrySet().stream()
            .sorted(Map.Entry.<String, Double>comparingByValue(Comparator.reverseOrder()))
            .limit(5)
            .map(e -> {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("itemId", e.getKey());
                m.put("nombre", e.getKey());
                m.put("score", e.getValue());
                m.put("compras", compras.getOrDefault(e.getKey(), 0));
                return m;
            })
            .collect(Collectors.toList());
    }
}
