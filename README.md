# strategy-gorbunov

Сервис торговой стратегии для учебной платформы **Teacher Trading Platform** (`https://omsu.7bits.it`). Сервис подключается к защищённому брокеру Kafka (`SASL_SSL` / `SCRAM-SHA-256`), регистрирует аккаунт и стратегию, отправляет периодический `heartbeat`, валидирует поток закрытых свечей `market.candle.closed` и публикует рекомендации `strategy.recommendation.created`. Выполнены лабораторные работы **1–3**: эндпоинт `GET /health`, загрузка `.env`, устойчивое подключение к Kafka с переподключением, регистрация с проверкой `causationId`, валидация свечей и дедупликация по `eventId`, заглушка `HOLD` со всеми полями трассировки, JUnit 5 тесты, Docker multi-stage сборка и GitHub Actions CI.

- **Автор:** Горбунов Денис Сергеевич, группа МПБ-401 (`gorbunov-ds`)
- **Трекер задач (GitHub Issues):** [tomikkooo/strategy-gorbunov/issues](https://github.com/tomikkooo/strategy-gorbunov/issues) *(зеркало в [docs/backlog.md](docs/backlog.md))*
- **Проектный документ:** [docs/project-description.md](docs/project-description.md)

## Документация

| Документ | Содержание |
| --- | --- |
| [docs/project-description.md](docs/project-description.md) | Проектное описание (ЛР 1): цели, границы, внешние системы, компоненты, роли, инструменты |
| [docs/architecture.md](docs/architecture.md) | Контекстная и компонентная схемы (Mermaid + [context.svg](docs/diagrams/context.svg), [components.svg](docs/diagrams/components.svg)) |
| [docs/use-cases.md](docs/use-cases.md) | Сквозная диаграмма последовательностей (Mermaid) и 5 сценариев использования (`UC-01`–`UC-05`) |
| [docs/requirements.md](docs/requirements.md) | Функциональные и нефункциональные требования (`FR`/`NFR`), ограничения, риски и матрица трассировки |
| [docs/backlog.md](docs/backlog.md) | План работ и бэклог задач (`TASK-01`–`TASK-09`) со статусами и критериями готовности |
| [docs/local-dev-guide.md](docs/local-dev-guide.md) | Шпаргалка по локальному запуску, `.env`, проверке Kafka, Docker Compose и Git |

## Выбранная стратегия

В качестве целевой стратегии выбрана **Donchian Breakout** (пробой ценового канала Дончиана за окно из последних $N$ свечей) с прогревом `HOLD` и закрытием внутридневной позиции в фазе `FLATTEN`. **На этапе ЛР 3** активна минимальная сквозная заглушка: на каждую корректную свечу сервис возвращает ровно одну рекомендацию `HOLD` (`confidence = 0`, `suggestedQuantity = 0`). Реализация полного алгоритма запланирована на ЛР 4, постоянное хранилище PostgreSQL + Flyway — на ЛР 5.

## Требования к окружению

- **Локально:** JDK 21 (глобально установленный Maven **не требуется** — используется `./mvnw`).
- **В контейнере:** Docker и Docker Compose.
- Секретные параметры задаются только через окружение или локальный `.env`, созданный из [`.env.example`](.env.example). Файл `.env` исключён из Git (`.gitignore`) и Docker-образа (`.dockerignore`).

## Сборка и запуск без IDE

### 1. Тесты и сборка одной командой
```bash
./mvnw test                  # запуск всех JUnit 5 тестов
./mvnw clean package         # сборка fat JAR: target/strategy-service-1.0.0.jar
```

### 2. Проверка подключения к Kafka (без регистрации аккаунта)
```bash
java -jar target/strategy-service-1.0.0.jar --check
```

### 3. Обычный запуск сервиса
```bash
java -jar target/strategy-service-1.0.0.jar
```

Сервис читает переменные окружения процесса, а при их отсутствии — значения из `.env` в текущей директории.

### 4. Проверка состояния `/health`
```bash
curl -i http://127.0.0.1:8080/health
```

Пример ответа (HTTP `200`, `Content-Type: application/json; charset=utf-8`):
```json
{
  "status": "UP",
  "service": "strategy-gorbunov",
  "version": "1.0.0",
  "components": {
    "messageBroker": {
      "status": "UP"
    },
    "registration": {
      "status": "UP"
    }
  }
}
```

### 5. Запуск в Docker Compose
```bash
docker compose up --build
```

Остановка выполняется корректно через `Ctrl+C` / `SIGTERM` (`docker compose down`).
