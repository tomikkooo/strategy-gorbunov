# strategy-gorbunov

Сервис торговой стратегии для учебной платформы **Teacher Trading Platform** (`https://omsu.7bits.it`).

- **Автор:** Горбунов Денис Сергеевич (группа `МПБ-401`)
- **Идентификатор аккаунта:** `gorbunov-ds`
- **Предварительно выбранная стратегия:** пробой ценового канала Дончиана (**Donchian Breakout**); на этапе ЛР 3 активна минимальная заглушка `HOLD`.
- **Стек:** Java 21, Apache Maven Wrapper (`./mvnw`), `kafka-clients 4.1.2`, Jackson, SLF4J/Logback, JDK `HttpServer`, JUnit 5, Docker.

## Документация проекта
- [Проектное описание (ЛР 1)](docs/project-description.md)
- [Архитектура и схемы (ЛР 2)](docs/architecture.md) — [context.svg](docs/diagrams/context.svg), [components.svg](docs/diagrams/components.svg)
- [Сценарии использования (ЛР 3)](docs/use-cases.md)
- [Требования, ограничения, риски и трассировка (ЛР 3)](docs/requirements.md)
- [План работ / бэклог (ЛР 2–3)](docs/backlog.md)

### Трекер задач (GitHub Projects)
> Ссылка на доску задач в GitHub Projects добавляется после публикации репозитория на GitHub: `TBD (зеркало задач хранится в docs/backlog.md)`.

## Требования к окружению
- **JDK 21** (установленный глобально Maven **не требуется** — используется `./mvnw`).
- Доступ в интернет при первой сборке (загрузка Maven и зависимостей) и к `omsu.7bits.it:9094` для работы с Kafka.
- Опционально: **Docker / Docker Compose** для контейнерного запуска.

## Настройка конфигурации
Скопируйте шаблон переменных окружения и заполните выданные преподавателем данные:

```bash
cp .env.example .env
```

> Файл `.env` добавлен в `.gitignore` — **не добавляйте секреты в Git**.
> Пароль Kafka передаётся только через `KAFKA_PASSWORD` и никогда не попадает в JSON-сообщения, логи или `/health`.

## Сборка, тесты и запуск (без IDE)

### 1. Сборка и запуск тестов одной командой
```bash
./mvnw clean package
```

Артефакт собирается в `target/strategy-service-1.0.0.jar`. Запустить только тесты:
```bash
./mvnw test
```

### 2. Проверка подключения к Kafka (без регистрации аккаунта)
```bash
java -jar target/strategy-service-1.0.0.jar --check
```

### 3. Обычный запуск сервиса
```bash
java -jar target/strategy-service-1.0.0.jar
```

Сервис автоматически подхватывает переменные окружения процесса (а при их отсутствии — значения из `.env` в текущей директории).

### 4. Проверка состояния `/health`
```bash
curl -i http://127.0.0.1:8080/health
```

Пример ответа:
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

### 5. Запуск в Docker
```bash
docker compose up --build
```

Остановка выполняется корректно через `Ctrl+C` / `SIGTERM` (`docker compose down`).
