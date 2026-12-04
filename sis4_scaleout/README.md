# SIS #4 — Scale-out and Resilience (Caching, Kafka Outbox, Resilience4j, Kubernetes & HPA)

**Автор:** Калмаханбет Нұрасыл Дінмұхаммедұлы (ID: 23B030297, Группа П2)  
**Дисциплина:** Backend for Highloaded Environment (Fall 2026)  
**Тема:** T3. To-Do / Task Tracker API — Caching, Asynchronous Events, Resilience & Kubernetes Autoscaling

---

## 1. Архитектура решения

Сервис из SIS #3 перенесён в Kubernetes-кластер (Docker Desktop `kind`, namespace `tasktracker`) и расширен тремя ключевыми слоями:

1. **Двухуровневое кэширование (`TaskCacheService`, `CacheConfig`):**
   * **L1 (In-process Caffeine):** до `10 000` записей на под, `TTL = 3 с`, `recordStats()`, coalescing одновременных промахов внутри пода.
   * **L2 (Shared Redis 7.4):** `maxmemory 256mb`, политика вытеснения `allkeys-lfu`, command timeout `150 ms`, connect timeout `1000 ms`.
   * **Invalidation (`Delete on Write` + Pub/Sub):** при `POST / PUT / PATCH / DELETE` приложение после коммита в PostgreSQL удаляет ключи в Redis (`DEL`) и публикует событие в канал `cache:invalidate`, чтобы **все поды** сбросили устаревшие записи из своего L1.
   * **Защита кэша (Лекция 5):**
     * *Avalanche:* случайный джиттер `ttl = base * (0.9 + 0.2 * random())`.
     * *Stampede (Dogpiling):* распределённый лок `SET lock:<key> <token> NX PX 1000` с атомарным Lua-освобождением; при недоступности Redis (`LockOutcome.REDIS_UNAVAILABLE`) ожидание пропускается и запрос сразу уходит в БД.
     * *Penetration:* негативное кэширование несуществующих ID маркером `"__NULL__"` на короткий `TTL = 45 с`.
   * **Неблокирующий старт Pub/Sub:** `RedisMessageListenerContainer` запускается асинхронно после `ApplicationReadyEvent` (`isAutoStartup() = false`), чтобы под мог стартовать и обслуживать трафик даже при падении Redis.

2. **Асинхронная обработка (`KafkaConfig`, `OutboxRelayService`, `TaskEventConsumer`):**
   * Выполнены все пункты **Kafka Review Checklist (Лекция 9)**:
     * **Никакого dual-write:** события (`TASK_CREATED`, `TASK_UPDATED`, `TASK_STATUS_CHANGED`, `TASK_ARCHIVED`) пишутся в таблицу `outbox_events` в **той же транзакции PostgreSQL**, что и изменения в `tasks`.
     * **Polling Relay (`OutboxRelayService`):** выбирает неотправленные события через `SELECT ... WHERE sent_at IS NULL ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED` (безопасно для нескольких подов) и обновляет `sent_at` только после подтверждения брокера.
     * **Продюсер и топики:** `acks=all`, `enable.idempotence=true`, `compression.type=lz4`, `linger.ms=2`, `batch.size=64KB`, `delivery.timeout.ms=30s`; ключ партиционирования — `userId` (сохраняется строгий порядок событий по пользователю); топики `task-events` и `task-events-dlt` имеют по `4` партиции (`replication-factor=1` для single-broker KRaft в локальном кластере; в production — `RF=3, min.insync.replicas=2`).
     * **Идемпотентный консюмер (`TaskEventConsumer`):** в одной `@Transactional` транзакции выполняет `INSERT INTO processed_events (event_id, event_type) ... ON CONFLICT DO NOTHING` и только при `rows == 1` пишет в `task_audit_log`. Оффсет Kafka подтверждается (`AckMode.MANUAL_IMMEDIATE`) строго **после коммита БД**.
     * **Dead Letter Topic (DLT):** `DefaultErrorHandler` с `FixedBackOff(100ms, 3)` после 3 неудачных попыток отправляет poison-сообщение в `task-events-dlt`, не блокируя партицию.

3. **Паттерны отказоустойчивости (`ResilienceConfig`, `GlobalExceptionHandler`):**
   * **`RateLimiter` (`apiTraffic`):** ограничивает входящий поток (в проде `5000 req/s` на под, для теста снижался до `15 req/s`) → при превышении возвращает `429 Too Many Requests` + `Retry-After: 1`.
   * **`Bulkhead` (`dbAccess`):** ограничивает конкурентные обращения к PostgreSQL (`maxConcurrentCalls=15 < DB_PRIMARY_POOL_SIZE=20`, `maxWaitDuration=30ms`) → при перегрузке мгновенный **Load Shedding** (`503 Service Unavailable` + `Retry-After: 1`) без исчерпания пула соединений и OOM.
   * **`CircuitBreaker` (`redisCache`):** окно `40` вызовов, порог ошибок `50%` / медленных вызовов (> `120 ms`) `60%`, `waitDurationInOpenState=5s` → при отказе Redis размыкает цепь и прозрачно переключает чтения на PostgreSQL.
   * **Graceful Shutdown & K8s Probes:** `server.shutdown=graceful`, `terminationGracePeriodSeconds=30`, `startupProbe`, `readinessProbe`, `livenessProbe` (`/actuator/health/...`).

---

## 2. Структура проекта и манифесты Kubernetes

* [`pom.xml`](./pom.xml), [`Dockerfile`](./Dockerfile) — Spring Boot 3.4.1, Java 21 (Virtual Threads + `G1GC`), Redis, Caffeine, Spring Kafka, Resilience4j, Actuator/Prometheus.
* [`sql/01_schema_sis4.sql`](./sql/01_schema_sis4.sql) — партиционированная таблица `tasks` с покрывающим и частичным индексами (из SIS #3) + `outbox_events`, `processed_events`, `task_audit_log`.
* [`sql/02_seed_data.sql`](./sql/02_seed_data.sql) — сидинг `20 000` пользователей и `250 000` задач.
* [`k8s/`](./k8s/) — манифесты для namespace `tasktracker`:
  * `00-namespace-config.yaml` — `Namespace`, `ConfigMap`, `Secret`
  * `01-postgres-pgbouncer.yaml` — `pg-primary`, `pg-replica` (streaming replication), `pgbouncer-primary`, `pgbouncer-replica` (`transaction` pooling)
  * `02-redis.yaml` — Redis 7.4 (`256mb`, `allkeys-lfu`)
  * `03-kafka.yaml` — Apache Kafka 3.9.0 (KRaft без ZooKeeper, 4 партиции)
  * `04-app.yaml` — `Deployment` `task-tracker-app` (`requests: 250m CPU / 384Mi`, `limits: 1000m CPU / 768Mi`) + `Service`
  * `05-hpa.yaml` — `HorizontalPodAutoscaler` (`minReplicas: 1`, `maxReplicas: 4`, целевой CPU `50%`, `scaleUp stabilizationWindowSeconds: 0`, `scaleDown: 45s`)
* [`loadtest/`](./loadtest/) — сценарии `k6` (`k6_cache_compare.js`, `k6_hpa_scaleout.js`).

---

## 3. Результаты замеров в Kubernetes

Все нагрузочные тесты выполнялись внутри кластера (`grafana/k6:0.55.0` Job → `http://task-tracker-svc.tasktracker.svc.cluster.local`), чтобы трафик балансировался через `kube-proxy` по всем подам без узкого места `kubectl port-forward`. Профиль нагрузки: **80% чтение / 20% запись** (`90%` чтений по горячему рабочему набору `userId 1..80`, записи по `1..20 000`).

### 3.1. Эффект кэширования (1 прогретый под, `150 RPS × 25 с`)

| Конфигурация | Успешных запросов | Throughput | Avg | p50 | p95 | p99 | `503` (Load Shedding) | `idx_scan` (Replica / Primary) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1A. Cache OFF (`CACHE_ENABLED=false`)** | `2 074 / 3 131` (`66.24%`) | `124.75 req/s` | `602.36 ms` | **`366.92 ms`** | `1.76 s` | **`2.02 s`** | `1 057` (`33.75%`) | `+1 609` / `+9` |
| **1B-Cold. Cache ON (холодный старт)** | `1 787 / 2 481` (`72.02%`) | `98.51 req/s` | `939.51 ms` | `570.66 ms` | `3.10 s` | `6.74 s` | `694` (`27.97%`, в первые 16 с) | `+157` / `+3` |
| **1B-Warm. Cache ON (прогретый L1+L2)** | **`3 746 / 3 747` (`99.97%`)** | **`149.87 req/s`** | **`66.30 ms`** | **`30.34 ms`** | **`313.92 ms`** | **`602.55 ms`** | **`1` (`0.02%`)** | **`+338` / `+8`** |

* **Итог:** включение прогретого L1 Caffeine + L2 Redis ускорило **`p50` в 12.1×** (`366.92 → 30.34 ms`), **`avg` в 9.1×** (`602.36 → 66.30 ms`), **`p99` в 3.4×** (`2.02 s → 602.55 ms`), подняло процент успешных ответов с **`66.24%` до `99.97%`**, и снизило число индексных сканов в PostgreSQL Replica в **4.8×** (`1 609 → 338`, при `3 006` запросах на чтение — **88.8% чтений обслужено из кэша**, `l1ListHitRate = 64.0%`, `l2Hits = +541`).

### 3.2. Горизонтальное автомасштабирование (HPA `1 → 4` пода, `k6_hpa_scaleout.js`)

Сценарий плавного разгона `150 → 300 → 600 → 900 → 200 RPS` (`105 с`):

| Время | Реплик (`Ready / Total`) | Метрика HPA (`CPU / Target 50%`) | Наблюдение |
| :--- | :---: | :---: | :--- |
| `T+0s` | `1 / 1` | `27% / 50%` | Старт разгона от `150 RPS` |
| `T+30s` | `1 / 3` | **`369% / 50%`** | Нагрузка > `385 RPS`, HPA запрашивает `3` пода |
| `T+45s` | `1 / 4` | **`398% / 50%`** | HPA добирает максимум `4` пода (`p5jg5`, `9rnls`, `wkdp6` стартуют) |
| `T+60s` | `3 / 4` | `398% / 50%` | Новые поды проходят startup/readiness и прогревают JIT |
| `T+75s..120s` | **`4 / 4`** | **`321–339% / 50%`** | Все 4 пода в балансировке, пик `900 iters/s` |

* **Результат всего разгона (`105 с`):** `48 203` запросов, средний throughput **`459.02 req/s`**, успешных `42 174` (`87.49%`), `min = 0.38 ms`, **`p50 = 47.41 ms`**, `avg = 221.62 ms`, `0` ошибок `500` (`6 029` ответов `503` пришлись на окно `T+35..65s`, пока новые поды проходили JIT-прогрев и ребалансировку Kafka).

### 3.3. Проверка сценариев отказа и resilience-паттернов

1. **Падение Redis (`kubectl scale deployment/redis --replicas=0`, `60 RPS × 15 с`):**
   * Успешно обслужено **`884 / 884` запросов (`100.00%`, `0.00%` failed)**, `p50 = 4.16 ms`, `avg = 89.05 ms`, `p99 = 1.14 s`.
   * Зафиксировано `1 989` срабатываний fallback в БД (`CircuitBreaker` открывался и после `kubectl scale deployment/redis --replicas=1` автоматически перешёл обратно в `CLOSED`).
2. **Rate Limiter (`RATE_LIMIT_PER_SEC=15`, серия из 30 быстрых запросов):**
   * Пропущено `16` запросов (`200 OK`), отклонено `14` запросов с кодом **`429 Too Many Requests`** и заголовком **`Retry-After: 1`**.
3. **Kafka Transactional Outbox + Idempotent Consumer + DLT:**
   * За серию нагрузочных прогонов: `outboxPending = 0`, `outboxSent = 9 641`, `processedEventsCount = 9 640`, `auditLogCount = 9 640`, `relayFailedBatches = 0` (расхождение ровно на 1 — poison-событие).
   * Проверка poison-сообщения (`POST /api/v1/diagnostics/poison-event`): после 3 ретраев сообщение попало в Dead Letter Topic `task-events-dlt` (`consumerDltCount = 1`), не заблокировав обработку остальных событий.

---

## 4. Bottleneck Analysis (Выявленные узкие места и способы устранения)

В ходе деплоя и нагрузочного тестирования выявлены 4 реальных узких места:

1. **ZGC Native Memory Overhead (`OOMKilled`, Exit Code 137):** при лимите контейнера `640Mi` и настройке `-XX:+UseZGC -XX:MaxRAMPercentage=75.0` процесс JVM выходил за пределы `640Mi` сразу после старта Tomcat из-за накладных расходов ZGC на мульти-маппинг и metaspace.
   * **Решение:** переключение на `G1GC` (`-Xms192m -Xmx384m -XX:MaxMetaspaceSize=160m`) и лимит `768Mi` (рабочее потребление стабилизировалось на `330–390 MiB`).
2. **Голодание пула `hikari-primary` (`total=10, active=10, waiting=10`, таймаут `2042 ms`):** когда `DB_PRIMARY_POOL_SIZE` (`10`) был меньше суммы `Bulkhead` (`20`) + `OutboxRelayService` + `KafkaConsumer` (`concurrency=2`), конкурирующие потоки ждали соединение к Primary > 1–2 с и забивали Bulkhead.
   * **Решение:** правило **`Hikari Primary (20) > Bulkhead (15) + Background Workers (3)`**, а `PgBouncer` мультиплексирует соединения от нескольких подов в `max_connections=100` PostgreSQL.
3. **Ложное срабатывание `CircuitBreaker` на Redis при CFS CPU throttling:** при лимите `600m` и пороге `slowCallDurationThreshold=45ms` паузы планировщика CPU в поде трактовались как медленные вызовы Redis, а `tryAcquireLock` при открытом брейкере ошибочно делал `sleep(20ms)` вместо быстрого обхода.
   * **Решение:** выделен явный статус `LockOutcome.REDIS_UNAVAILABLE`, `limits.cpu` поднят до `1000m`, `slowCallDurationThreshold` увеличен до `120 ms` (`REDIS_TIMEOUT_MS=150ms`), а сжатие Kafka переведено с `zstd` на менее CPU-ёмкий `lz4`.
4. **Прогрев новых подов при Scale-out (`T+35..65s`):** на 1-ядерной квоте новые поды первые ~35–40 с тратят `770–998m` CPU на JIT-компиляцию Spring Boot и ребалансировку консюмеров Kafka. Кроме того, в одном процессе совмещены HTTP API и фоновый Kafka Consumer/Outbox Relay.
   * **Как масштабировать дальше в production:** вынести `OutboxRelayService` + `TaskEventConsumer` в отдельный `Deployment` воркера (чтобы HTTP-поды не теряли CPU на ребаланс и обработку очереди), держать `minReplicas >= 2` и добавить `lifecycle.preStop: sleep 5` для безударного удаления пода из `kube-proxy` при scale-in.

---

## 5. Запуск и воспроизведение

```powershell
# 1. Модульные тесты (9 тестов: кэш, CircuitBreaker, RateLimiter, Bulkhead, Kafka consumer, routing)
$env:JAVA_HOME = "C:\Users\kalma\.jdks\ms-21.0.13.0.2"
.\mvnw.cmd test

# 2. Сборка JAR и Docker-образа
.\mvnw.cmd package -DskipTests
docker build -t task-tracker-sis4:1.0.4 .

# 3. Деплой в Kubernetes (Docker Desktop / kind с metrics-server)
kubectl apply -f k8s/00-namespace-config.yaml
kubectl apply -f k8s/01-postgres-pgbouncer.yaml
kubectl apply -f k8s/02-redis.yaml
kubectl apply -f k8s/03-kafka.yaml
kubectl apply -f k8s/04-app.yaml
kubectl apply -f k8s/05-hpa.yaml

# 4. Накатить схему БД и сидинг (после готовности pg-primary)
$pgPod = kubectl get pod -n tasktracker -l app=pg-primary -o jsonpath="{.items[0].metadata.name}"
Get-Content .\sql\01_schema_sis4.sql -Raw | kubectl exec -i -n tasktracker $pgPod -- psql -U taskuser -d tasktracker
Get-Content .\sql\02_seed_data.sql -Raw | kubectl exec -i -n tasktracker $pgPod -- psql -U taskuser -d tasktracker

# 5. Диагностика состояния кэша, Resilience4j, Outbox и Kafka
kubectl port-forward -n tasktracker svc/task-tracker-svc 18080:80
Invoke-RestMethod http://localhost:18080/api/v1/diagnostics/status
```

---

## 6. AI Disclosure

В соответствии с академической политикой курса (Level D): генеративный ИИ использовался для генерации шаблонного кода конфигурации Spring Boot / Resilience4j / Spring Kafka (`TaskCacheService`, `OutboxRelayService`, `TaskEventConsumer`, `ResilienceConfig`), YAML-манифестов Kubernetes и сценариев нагрузочного тестирования `k6`. Все архитектурные параметры (размеры пулов Hikari/Bulkhead, выбор `G1GC` вместо `ZGC`, таймауты Redis/CircuitBreaker, схема `outbox_events` / `processed_events` и выводы bottleneck analysis) проверены на живом кластере и проанализированы автором для устной защиты.
