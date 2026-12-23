# План работ и бэклог задач (ЛР 2–3)

Этот файл дублирует структуру доски задач (для GitHub Projects / Jira), чтобы план работ всегда оставался в Git рядом с кодом и требованиями.

| ID | Задача | Этап | Связь | Ожидаемый результат | Критерии готовности (DoD) | Статус |
|---|---|---|---|---|---|---|
| TASK-01 | Каркас Java 21, Maven Wrapper, Docker и `GET /health` | ЛР 1 | FR-01, NFR-06, NFR-07 | Запускаемый сервис и контейнер | Сборка `./mvnw package`, HTTP 200 `/health` с 4 обязательными полями, `SIGTERM` работает | Done |
| TASK-02 | Подключение к защищённой Kafka (`SASL_SSL` / `SCRAM-SHA-256`) | ЛР 2 | FR-02, NFR-01, NFR-02 | Режим `--check` и клиент с reconnect | Логин/пароль из env, `allow.auto.create.topics=false`, backoff 2–30 с, без падения процесса | Done |
| TASK-03 | Регистрация сервиса и `heartbeat` раз в 5 с | ЛР 2 | FR-03, FR-04, FR-05 | Сервис виден в UI платформы как `ONLINE` | Подписка до запроса, проверка `causationId`, стабильные ID, отказ останавливает торговлю | Done |
| TASK-04 | Подписка на свечи, модели JSON и валидация `market.candle.closed` | ЛР 2–3 | FR-06, FR-09 | Устойчивое чтение и валидация свечей | Проверка `schemaVersion="1.0"`, `BigDecimal` OHLC, некорректная запись не роняет поток | Done |
| TASK-05 | Публикация `strategy.recommendation.created` (`HOLD`) и тесты | ЛР 3 | FR-07, FR-08, FR-10, NFR-03, NFR-05 | Платформа принимает рекомендации `HOLD` | Все поля связи, `signal=HOLD`, `confidence=0`, `qty=0`, дедупликация в памяти, JUnit 5 тесты | Done |
| TASK-06 | Документация, SVG-схемы, сценарии и требования | ЛР 1–3 | NFR-06 | Полный комплект доков в Git | Согласованность между `project-description`, `architecture`, `use-cases`, `requirements`, `README` | Done |
| TASK-07 | Реализация алгоритма Donchian Breakout в памяти | ЛР 4 | — | Сигналы `BUY`/`SELL`/`HOLD` с прогревом | Окно N свечей на `runId + instrument`, `FLATTEN` закрытие, тесты `BUY/SELL/HOLD`/прогрев | Backlog |
| TASK-08 | Подключение PostgreSQL и Flyway-миграций | ЛР 5 | — | Восстановление состояния после рестарта | Docker Compose с PostgreSQL, транзакционная запись и `UNIQUE(source_event_id)` | Backlog |
| TASK-09 | Настройка GitHub Actions CI | ЛР 4 | NFR-05 | Автозапуск `./mvnw test` и сборки на push/PR | Workflow `.github/workflows/ci.yml` для ветки `main` | Done |
