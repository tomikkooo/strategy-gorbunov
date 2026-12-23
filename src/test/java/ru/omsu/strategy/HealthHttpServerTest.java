package ru.omsu.strategy;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import ru.omsu.strategy.health.ComponentHealth;
import ru.omsu.strategy.health.HealthHttpServer;
import ru.omsu.strategy.health.HealthRegistry;
import ru.omsu.strategy.processing.JsonCodec;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.*;

class HealthHttpServerTest {

    @Test
    void healthEndpointReturnsRequiredJsonAndTracksDegradation() throws Exception {
        HealthRegistry registry = new HealthRegistry("strategy-gorbunov", "1.0.0");
        registry.setComponent("messageBroker", ComponentHealth.up());
        HealthHttpServer server = new HealthHttpServer("127.0.0.1", 0, registry);
        server.start();
        try {
            HttpClient client = HttpClient.newHttpClient();
            URI uri = URI.create("http://127.0.0.1:" + server.getBoundPort() + "/health");

            HttpResponse<String> upResp = client.send(
                    HttpRequest.newBuilder(uri).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, upResp.statusCode());
            assertTrue(upResp.headers().firstValue("Content-Type").orElse("").contains("application/json"));

            JsonNode upJson = JsonCodec.mapper().readTree(upResp.body());
            assertEquals("UP", upJson.get("status").asText());
            assertEquals("strategy-gorbunov", upJson.get("service").asText());
            assertEquals("1.0.0", upJson.get("version").asText());
            assertEquals("UP", upJson.get("components").get("messageBroker").get("status").asText());

            registry.setComponent("messageBroker", ComponentHealth.down("connection unavailable"));
            HttpResponse<String> degradedResp = client.send(
                    HttpRequest.newBuilder(uri).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, degradedResp.statusCode());
            JsonNode degradedJson = JsonCodec.mapper().readTree(degradedResp.body());
            assertEquals("DEGRADED", degradedJson.get("status").asText());
            assertEquals("DOWN", degradedJson.get("components").get("messageBroker").get("status").asText());
            assertFalse(degradedResp.body().contains("password"));
            assertFalse(degradedResp.body().contains("secret"));

            HttpResponse<String> notFound = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.getBoundPort() + "/unknown")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(404, notFound.statusCode());
        } finally {
            server.stop(0);
        }
    }
}
