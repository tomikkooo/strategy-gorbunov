package ru.omsu.strategy.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RegistrationResultPayload(
        String secretKey,
        String accountId,
        String groupId,
        String strategyId,
        String serviceName,
        String status,
        String reason
) {
}
