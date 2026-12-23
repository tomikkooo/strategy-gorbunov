package ru.omsu.strategy.health;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ComponentHealth(String status, String details) {

    public static ComponentHealth up() {
        return new ComponentHealth("UP", null);
    }

    public static ComponentHealth down(String details) {
        return new ComponentHealth("DOWN", details);
    }

    public static ComponentHealth unknown(String details) {
        return new ComponentHealth("UNKNOWN", details);
    }
}
