package ru.omsu.strategy.health;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Потокобезопасный реестр состояний внутренних компонентов сервиса для ответа GET /health.
 */
public class HealthRegistry {

    private final String serviceName;
    private final String version;
    private final Map<String, ComponentHealth> components = new ConcurrentHashMap<>();

    public HealthRegistry(String serviceName, String version) {
        this.serviceName = serviceName;
        this.version = version;
    }

    public void setComponent(String name, ComponentHealth health) {
        components.put(name, health);
    }

    public Map<String, Object> snapshot() {
        Map<String, ComponentHealth> ordered = new LinkedHashMap<>();
        components.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(e -> ordered.put(e.getKey(), e.getValue()));

        boolean allUp = ordered.values().stream()
                .allMatch(c -> "UP".equals(c.status()));

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", allUp ? "UP" : "DEGRADED");
        body.put("service", serviceName);
        body.put("version", version);
        body.put("components", Collections.unmodifiableMap(ordered));
        return body;
    }
}
