package ru.omsu.strategy.health;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.omsu.strategy.processing.JsonCodec;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Минимальный HTTP-сервер на базе стандартного JDK HttpServer.
 * Обслуживает единый адрес проверки состояния GET /health без авторизации.
 */
public class HealthHttpServer {

    private static final Logger log = LoggerFactory.getLogger(HealthHttpServer.class);

    private final HttpServer server;
    private final HealthRegistry registry;

    public HealthHttpServer(String host, int port, HealthRegistry registry) throws IOException {
        this.registry = registry;
        this.server = HttpServer.create(new InetSocketAddress(host, port), 0);
        this.server.createContext("/", this::handle);
    }

    public void start() {
        server.start();
        log.info("HTTP health server started host={} port={}",
                server.getAddress().getHostString(), server.getAddress().getPort());
    }

    public int getBoundPort() {
        return server.getAddress().getPort();
    }

    public void stop(int delaySeconds) {
        server.stop(delaySeconds);
        log.info("HTTP health server stopped");
    }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String method = exchange.getRequestMethod();

        if (!"/health".equals(path)) {
            sendJson(exchange, 404, "{\"error\":\"not_found\"}");
            return;
        }
        if (!"GET".equalsIgnoreCase(method)) {
            exchange.getResponseHeaders().set("Allow", "GET");
            sendJson(exchange, 405, "{\"error\":\"method_not_allowed\"}");
            return;
        }

        String json = JsonCodec.writeString(registry.snapshot());
        sendJson(exchange, 200, json);
    }

    private void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
