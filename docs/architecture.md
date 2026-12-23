# Архитектура и схемы (ЛР 2)

Исходники схем хранятся в Git в формате standalone SVG (открываются в любом браузере и на GitHub без дополнительных плагинов) и дублируются в Mermaid для быстрого текстового diff.

- [Контекстная схема (SVG)](diagrams/context.svg)
- [Компонентная схема (SVG)](diagrams/components.svg)

---

## 1. Контекстная схема

Показывает место `strategy-gorbunov` в системе Teacher Trading Platform и направления всех внешних взаимодействий.

```mermaid
flowchart LR
    Student["Студент (Горбунов Д. С., МПБ-401)\nразработчик / оператор"]
    Teacher["Преподаватель\nзаказчик / администратор"]
    Service["strategy-gorbunov\n(Java 21, Docker, :8080)"]
    Kafka["Kafka Broker\nomsu.7bits.it:9094\nSASL_SSL / SCRAM-SHA-256"]
    Platform["Teacher Trading Platform\nhttps://omsu.7bits.it"]
    PG[("PostgreSQL (ЛР 5)\nпланируется")]

    Student -- "env, запуск, GET /health" --> Service
    Teacher -. "проверка GET /health" .-> Service
    Teacher -- "HTTPS: ключи, прогоны, учёт ЛР" --> Platform
    Service -- "registration.request, heartbeat, recommendation.created" --> Kafka
    Kafka -- "registration.result, market.candle.default, recommendation.result" --> Service
    Kafka -- "регистрация, heartbeat, рекомендации" --> Platform
    Platform -- "свечи, результаты" --> Kafka
    Service -. "миграции и состояние (ЛР 5)" .- PG
```

---

## 2. Компонентная схема

Отражает только реальные модули кода из `src/main/java/ru/omsu/strategy` (и явно помеченный задел на ЛР 5).

```mermaid
flowchart TB
    subgraph APP["strategy-gorbunov (Java 21)"]
        Main["StrategyApplication\n(main, --check, shutdown hook)"]
        Config["AppConfig\n(env / .env, валидация, маскирование)"]
        Health["HealthHttpServer + HealthRegistry\n(GET /health)"]
        KFactory["KafkaConfigFactory\n(SASL_SSL, SCRAM-SHA-256, JAAS)"]
        Worker["StrategyKafkaWorker\n(регистрация, heartbeat, reconnect, commitSync)"]
        Proc["CandleProcessingService\n(парсинг, дедупликация, порядок)"]
        Val["CandleValidator\n(обёртка, schemaVersion, OHLC)"]
        Dedup["InMemoryDedupStore\n(LinkedHashMap 4096)"]
        Builder["HoldRecommendationBuilder\n(HOLD stub; ЛР 4: DonchianStrategyEngine)"]
        Log["SLF4J + Logback\n(UTC логи без секретов)"]
    end

    Kafka["Kafka Broker\nomsu.7bits.it:9094"]
    PG[("PostgreSQL + Flyway\n(ЛР 5)")]

    Main --> Config
    Main --> KFactory
    KFactory --> Worker
    Worker --> Health
    Worker -- "входящие свечи" --> Proc
    Proc --> Val
    Proc --> Dedup
    Proc --> Builder
    Builder -- "recommendation.created" --> Worker
    Worker <--> Kafka
    Proc -. "транзакционная запись (ЛР 5)" .-> PG
```

## 3. Ключевые архитектурные решения
1. **Две раздельные Kafka consumer-группы:** `${KAFKA_GROUP_ID}.answers` (ответы регистрации и результаты рекомендаций) и `${KAFKA_GROUP_ID}.candles` (поток свечей). Это гарантирует, что подписка на ответы активируется **до** отправки `account.registration.request` и не смешивается со свечами.
2. **Подтверждение offset только после обработки (`enable.auto.commit = false`):** если отправка `HOLD` в Kafka упала, `commitSync` не вызывается, и свеча будет перечитана после восстановления соединения.
3. **Защита от сбоев брокера:** внешний цикл переподключения с экспоненциальной задержкой (2 с → 30 с) обновляет компонент `messageBroker` в `/health` и не завершает JVM-процесс.
4. **Независимый `/health`:** встроенный JDK `HttpServer` работает на отдельном потоке и отвечает `200 OK` даже во время переподключения к Kafka (`status = DEGRADED`).
