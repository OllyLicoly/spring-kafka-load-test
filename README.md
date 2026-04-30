# Spring Boot + Kafka load test stub

Тестовое приложение для задания по интеграции Spring Boot сервиса с Kafka.

## Что делает приложение

### POST /api/data
Принимает JSON вида:

```json
{"id":"12345"}
````

Сохраняет `id` во внутренний буфер.

Когда в буфере накапливается 100 элементов:

* все накопленные `id` отправляются в Kafka в топик `test-topic`
* буфер очищается

### GET /api/data

Читает новые сообщения из Kafka из топика `test-topic` и возвращает их в виде JSON-массива.

После успешного чтения выполняется commit offset, поэтому при следующем вызове возвращаются только новые сообщения.

---

## Используемые технологии

* Java
* Spring Boot
* Apache Kafka
* Docker Compose

---

## Запуск Kafka

В корне проекта выполнить:

```bash
docker compose up -d
```

Kafka будет доступна на:

```text
localhost:9092
```

Топик для работы приложения:

```text
test-topic
```

---

## Запуск приложения

```bash
mvn spring-boot:run
```

Приложение будет доступно по адресу:

```text
http://localhost:8080
```

---

## Примеры запросов

### POST

```http
POST /api/data
Content-Type: application/json
```

```json
{"id":"12345"}
```

### GET

```http
GET /api/data
```

Пример ответа:

```json
["12345","67890","54321"]
```

---

## Проверка работы

1. Запустить Kafka через `docker compose up -d`
2. Запустить Spring Boot приложение
3. Отправлять POST-запросы на `/api/data`
4. После накопления 100 элементов проверить появление сообщения в Kafka
5. Вызвать GET `/api/data` и убедиться, что новые сообщения прочитаны
6. Повторный GET должен вернуть только новые сообщения, поступившие после предыдущего чтения

---


## Скриншот Kafka Tool

Скриншот с созданным топиком и сообщениями:

```text
screenshots/kafka-tool.JPG
```

---



## Задание 2.2. Monitoring: Prometheus + Grafana

В рамках дополнительного задания был настроен мониторинг Spring Boot приложения и Kafka через Prometheus и Grafana.

---

### Что добавлено

В Spring Boot приложение добавлены зависимости:

- `spring-boot-starter-actuator`
- `micrometer-registry-prometheus`

Метрики приложения доступны по адресу:

```text
http://localhost:8080/actuator/prometheus
````

Для Kafka настроены:

* JMX Exporter для Kafka broker metrics;
* Kafka Exporter для consumer lag;
* Prometheus для сбора метрик;
* Grafana для визуализации.

Prometheus собирает метрики из трёх источников:

* Spring Boot app;
* Kafka JMX Exporter;
* Kafka Exporter.

Dashboard экспортирован в файл:

```text
grafana/kafka-spring-boot-monitoring-dashboard.json
```

### Запуск

Перед запуском нужно скачать JMX Exporter jar:

```bash
curl.exe -L -o kafka-jmx-exporter/jmx_prometheus_javaagent.jar https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.20.0/jmx_prometheus_javaagent-0.20.0.jar
```

Запуск инфраструктуры:

```bash
docker compose up -d
```

Создание Kafka topic:

```bash
docker exec -it kafka bash -c "KAFKA_OPTS= kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic test-topic --partitions 1 --replication-factor 1"
```

Prometheus:

```text
http://localhost:9090
```

Grafana:

```text
http://localhost:3000
```


### Dashboard

В Grafana был создан dashboard `Kafka + Spring Boot Monitoring`.

Основные панели:

* HTTP POST / GET rate;
* Average POST duration;
* POST duration p95;
* Kafka messages in rate;
* Kafka Produce requests rate;
* Spring KafkaTemplate send rate;
* Kafka consumer lag;
* Max consumer lag;
* JVM heap memory;
* GC pause time;
* Max GC pause;
* JVM live threads;
* Spring Boot process CPU usage.

---

## Результаты часового теста

Параметры теста:

* POST `/api/data` — 5 TPS;
* GET `/api/data` — 1 TPS;
* длительность — 1 час.

### Consumer lag

Максимальный consumer lag составил:

```text
1 message
```

Это видно на графиках `Kafka consumer lag` и `Max consumer lag`.

Lag периодически поднимался до `1` и возвращался к `0`. Накопительного роста lag не было.

### GC pauses

Длительных GC-пауз больше `100 ms` не было.

Максимальная GC-пауза была около:

```text
3 ms
```

Связи между GC-паузами и пиками нагрузки не наблюдалось.

### POST duration

Средняя длительность POST-запросов была примерно:

```text
0.36–0.40 ms
```

95-й перцентиль был около:

```text
0.96 ms
```

Заметного роста времени ответа во время теста не было.

### HTTP POST и Kafka messages

Количество POST-запросов и Kafka-сообщений отличается ожидаемо.

Во время теста:

* HTTP POST rate был около `5 req/s`;
* Kafka messages in rate был около `0.05 msg/s`.

Причина — batch-логика приложения:

```text
100 POST-запросов = 1 Kafka message
```

То есть расхождение не является ошибкой.

### CPU usage

CPU Spring Boot приложения был низким, примерно до:

```text
0.2%
```

100% одного ядра не было утилизировано.

### Вывод

При нагрузке 5 TPS POST и 1 TPS GET приложение работало стабильно:

* throughput держался на целевых значениях;
* consumer lag не накапливался;
* GC-пауз больше 100 ms не было;
* CPU usage был низким;
* heap memory имел нормальный пилообразный график.

---

## Дополнительный стресс-тест

Параметры стресс-теста:

* POST `/api/data` — 50 TPS;
* GET `/api/data` — 0.05 TPS;
* длительность — 10 минут.

### Результаты

Для демонстрации проблемной ситуации частота POST-запросов была повышена до 50 TPS, а частота GET-запросов была снижена до 0.05 TPS. Так как чтение из Kafka выполняется через GET, consumer стал читать сообщения реже, чем producer записывал данные.

На графике `Kafka consumer lag` видно накопление отставания до ~18 сообщений. При этом `Kafka messages in rate`, `Kafka Produce requests rate` и `Spring KafkaTemplate send rate` оставались стабильными около 0.5 msg/s / req/s. Это показывает, что producer продолжал писать данные в Kafka, а проблема была именно в недостаточной скорости чтения consumer.

Первыми проблему показали метрики `Kafka consumer lag` и `Max consumer lag`.