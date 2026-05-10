# Smart Warehouse — Event-Driven State Management

Event-driven система управления складом на базе Kafka + Cassandra.

## Архитектура

```
+---------------+   +-----------+   +------------------+
|  WMS Service  |-->|   Kafka   |-->| Consumer Service |
|  (Producer)   |   | (Events)  |   +------------------+
+---------------+   +-----------+            |
                                             |
       +---------------------+--------------+------------------+
       |                     |                                 |
       v                     v                                 v
  +----------+        +-------------+             +----------------------+
  | DLQ Topic|        | Cassandra   |             | Prometheus + Grafana |
  | (Errors) |        |  (3-node)   |             +----------------------+
  +----------+        +-------------+
```

## Сервисы и порты

| Сервис              | URL                               |
|---------------------|-----------------------------------|
| WMS Producer        | http://localhost:8080             |
| Warehouse Consumer  | http://localhost:8081             |
| Consumer Health     | http://localhost:8081/health      |
| Consumer Metrics    | http://localhost:8081/actuator/prometheus |
| Schema Registry     | http://localhost:8083             |
| Prometheus          | http://localhost:9090             |
| Grafana             | http://localhost:3000 (admin/admin) |
| Cassandra           | localhost:9042                    |

## Стек

- **Java 25** + **Spring Boot 4.1.0-RC1** (Spring Framework 7.x)
- **Apache Kafka** (KRaft mode, Confluent Platform 7.6.0)
- **Confluent Schema Registry** + **Avro** (kafka-avro-serializer 7.6.0)
- **Apache Cassandra 4.1** (3-node cluster)
- **Prometheus 2.51** + **Grafana 10.4**
- **Maven 3.9**

## Модель данных Cassandra

### Ключевые принципы

Таблицы спроектированы **под запросы** (Query-first design). Данные денормализованы в 3 таблицы для трёх access pattern, обновляются атомарно через **LOGGED BATCH**.

| Таблица | Partition Key | Clustering Key | Назначение |
|---------|--------------|----------------|------------|
| `inventory_by_product_zone` | `(product_id, zone_id)` | — | Прямой lookup по (товар, зона) |
| `inventory_by_product` | `product_id` | `zone_id ASC` | Все зоны для товара |
| `inventory_by_zone` | `zone_id` | `product_id ASC` | Все товары в зоне |
| `processed_events` | `event_id` | — | Идемпотентность |
| `orders` | `order_id` | — | Статус заказов |
| `event_log` | `product_id` | `event_timestamp DESC, event_id` | Аудит |

### Consistency Levels

- **Записи: QUORUM** — запись успешна только если подтверждена большинством нод (2 из 3). Гарантирует durability даже при потере одной ноды.
- **Чтения: ONE** — читаем с одной ноды. Выбрано ради throughput; приемлемо для склада, где допускается небольшая eventual consistency. При QUORUM на запись хотя бы одна нода всегда содержит актуальные данные.

## Kafka Processing Guarantees

### At-least-once семантика

Offset коммитится **только после** успешной записи в Cassandra. Consumer group: `warehouse-state-consumer`. `enable.auto.commit=false`, `AckMode=MANUAL_IMMEDIATE`.

### Идемпотентность

Перед обработкой события проверяется таблица `processed_events` по `event_id`. Дубль → `DUPLICATE_EVENT` → событие пропускается, offset коммитится. Маркировка `processed_events` включена в тот же LOGGED BATCH, что и обновление инвентаря.

### Обработка событий вне порядка

Timestamp-based guard: каждая запись в `inventory_by_product_zone` хранит `last_event_timestamp`. Если `event.timestamp <= last_event_timestamp` → событие помечается как `STALE_EVENT` и игнорируется.

## Dead Letter Queue (DLQ)

Топик: `warehouse-events-dlq`. Сообщения в JSON-формате:

```json
{
  "originalEvent": { "...": "..." },
  "errorReason": "Invalid quantity: -5 (must be positive)",
  "errorCode": "VALIDATION_ERROR",
  "failedAt": "2026-05-10T12:00:00Z",
  "kafkaMetadata": { "partition": 0, "offset": 42 }
}
```

Consumer **не падает** при ошибке — отправляет событие в DLQ, коммитит offset и продолжает обработку.

## Мониторинг

### Метрики (`/actuator/prometheus`)

| Метрика | Тип | Описание |
|---------|-----|----------|
| `events_processed_total{event_type}` | Counter | Обработанные события по типу |
| `event_processing_duration_seconds` | Histogram | Время обработки одного события |
| `cassandra_write_errors_total` | Counter | Ошибки записи в Cassandra |
| `consumer_lag{topic,partition}` | Gauge | Отставание consumer (обновляется каждые 10 сек) |

### Grafana Dashboard

Автоматически провижионируется при старте. 4 панели: lag, throughput, Cassandra errors, p99 latency.

### Алерты Prometheus

- `HighConsumerLag` — lag > 100 сообщений
- `CassandraWriteErrors` — rate > 0.1 ошибок/сек

## Schema Evolution (Avro)

Используется `TopicNameStrategy` (subject = `warehouse-events-value`).

| Версия | Изменение | Совместимость |
|--------|-----------|---------------|
| V1 | Базовая схема | — |
| V2 | Добавлено поле `supplier_id: ["null","string"] default null` | BACKWARD |

### Как добавить новую версию схемы

1. Добавить поле в `.avsc` с типом `["null", "T"]` и `"default": null` (backward compatibility)
2. Зарегистрировать новую схему в Schema Registry: `POST /subjects/{subject}/versions`
3. Проверить совместимость: `POST /compatibility/subjects/{subject}/versions/latest`
4. Обновить Java-класс (`mvn generate-sources`)
5. Обновить обработчик в consumer если новое поле влияет на логику
6. Для хранения нового поля в Cassandra: `ALTER TABLE ... ADD new_field text;`

## E2E Demo

```bash
docker-compose up -d
# подождать готовности (2-3 минуты для Cassandra cluster)
./run.sh
```

## Блоки реализации

- **Блок 1 (задачи 1-4):** Consumer group, at-least-once, модель данных, обработка событий, идемпотентность
- **Блок 2 (задачи 5-7):** LOGGED BATCH консистентность, out-of-order guard, DLQ
- **Блок 3 (задачи 8-10):** 3-node Cassandra cluster, Prometheus+Grafana, Schema Evolution
