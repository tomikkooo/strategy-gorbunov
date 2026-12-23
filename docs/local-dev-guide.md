# Шпаргалка по локальной разработке и запуску

Короткое руководство для работы с `strategy-gorbunov` без IDE: конфигурация, сборка, проверка Kafka, Docker и Git.

## 1. Настройка `.env`

1. Скопируйте шаблон:
   ```bash
   cp .env.example .env
   chmod 600 .env
   ```
2. Заполните выданные преподавателем параметры:
   - `KAFKA_USERNAME` и `ACCOUNT_SECRET_KEY` — ключ пары (совпадают).
   - `KAFKA_PASSWORD` — секрет пары (передаётся только в аутентификацию брокера).
   - `CANDLE_TOPIC` — топик свечей (для студенческих аккаунтов: `market.candle.default`).
   - `ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID`, `STRATEGY_ID`, `SERVICE_NAME`, `KAFKA_GROUP_ID`.

> **Важно:** никогда не добавляйте `.env` в Git. Он уже указан в `.gitignore` и `.dockerignore`. Перед коммитом можно проверить отсутствие секретов командой `git status`.

## 2. Сборка и тесты (Maven Wrapper)

Устанавливать Maven глобально не нужно — используется `./mvnw`:

```bash
./mvnw test                  # прогнать все JUnit 5 тесты
./mvnw clean package         # пересобрать fat JAR в target/strategy-service-1.0.0.jar
```

## 3. Проверка Kafka и запуск сервиса

### Проверка подключения без регистрации аккаунта
```bash
java -jar target/strategy-service-1.0.0.jar --check
```
Команда проверяет TLS-сертификат, авторизацию `SASL_SSL` / `SCRAM-SHA-256` и наличие всех 6 обязательных топиков, не создавая аккаунт на платформе.

### Обычный запуск
```bash
java -jar target/strategy-service-1.0.0.jar
```
Остановка выполняется через `Ctrl+C` (или `SIGTERM`) — срабатывает `shutdown-hook`, который корректно закрывает Kafka-клиенты и HTTP-сервер.

### Проверка состояния `GET /health`
В отдельном терминале:
```bash
curl -i http://127.0.0.1:8080/health
```
- `status: "UP"` — брокер доступен и регистрация подтверждена (`REGISTERED`).
- `status: "DEGRADED"` — сервис жив, но один из компонентов недоступен или ещё инициализируется (детали в `components.*.details`).

## 4. Запуск в Docker Compose

```bash
docker compose up --build    # сборка образа и запуск контейнера
docker compose logs -f       # просмотр логов
docker compose down          # корректная остановка
```

Файл `.env` подключается в контейнер автоматически через `env_file` и не запекается в Docker-образ (исключён в `.dockerignore`).

## 5. Git-поток и проверка перед push

```bash
git status                   # убедиться, что .env и target/ не отслеживаются
git log --oneline -n 5       # проверить историю коммитов
git push -u origin main      # отправить ветку main на GitHub
```

## 6. Частые проблемы

| Симптом | Что проверить |
|---|---|
| `Authentication failed` в `--check` | `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `SCRAM-SHA-256` и что аккаунт создан в Kafka |
| `Отсутствуют обязательные топики` | Точное имя `CANDLE_TOPIC` и права доступа ключа |
| `registration: DOWN` в `/health` | Значение `ACCOUNT_SECRET_KEY` (должен быть ключ, не пароль Kafka) |
| Сервис `OFFLINE` на платформе | Работает ли процесс и уходит ли `heartbeat` раз в 5 секунд |
| Не приходят свечи | Уникален ли `KAFKA_GROUP_ID` и запущен ли прогон в `CANDLE_TOPIC` |
