# SIS #3 — Database Tuning (PostgreSQL, Indexing, Partitioning, Replicas & PgBouncer)

**Автор:** Калмаханбет Нұрасыл Дінмұхаммедұлы (ID: 23B030297, Группа П2)  
**Дисциплина:** Backend for Highloaded Environment (Fall 2026)  
**Тема:** T3. To-Do / Task Tracker API — Database Layer Implementation & Tuning  

---

## 1. Архитектура слоя данных

Сервис переведён с in-memory хранения (SIS #2) на **Spring Boot 3.4 + Java 21 (Virtual Threads) + `JdbcTemplate` + PostgreSQL 16**.

Компоненты инфраструктуры ([docker-compose.yml](./docker-compose.yml)):
* **`pg-primary`** (`:5434` на хосте / `:5432` в Docker-сети, чтобы не конфликтовать с локальным PostgreSQL на `5432`) — мастер-узел PostgreSQL 16 (WAL streaming, `pg_stat_statements`, role-level таймауты `statement_timeout=2s`, `lock_timeout=500ms`, `idle_in_transaction_session_timeout=10s`).
* **`pg-replica`** (`:5433`) — асинхронная read-only реплика (`hot_standby=on`), инициализируется через `pg_basebackup`.
* **`pgbouncer-primary`** (`:6432`) и **`pgbouncer-replica`** (`:6433`) — пулеры соединений в режиме **`transaction`** (`POOL_MODE=transaction`, `DEFAULT_POOL_SIZE=20/25`, `MAX_CLIENT_CONN=1000`). В JDBC URL задано `prepareThreshold=0` для корректного мультиплексирования транзакций через PgBouncer.

### Реализованные паттерны в Java
* **Маршрутизация чтения и записи (`ReplicationRoutingDataSource` + `LazyConnectionDataSourceProxy`):**
  * Записи (`POST`, `PUT`, `PATCH`, `DELETE`) всегда идут на **Primary**.
  * Чтения с `@Transactional(readOnly = true)` идут на **Replica**, но:
    1. **Read-your-own-writes (`ReadYourOwnWritesTracker`):** в течение `3000 ms` после мутации пользователя его чтения направляются на **Primary**, чтобы он не увидел устаревшие данные из-за лага репликации.
    2. **Lag Monitor (`ReplicaLagMonitor`):** каждые `2000 ms` проверяется `pg_last_wal_receive_lsn()` против `pg_last_wal_replay_lsn()` и `now() - pg_last_xact_replay_timestamp()` (если полученный WAL ещё не доигран). Если лаг превышает `1000 ms` или реплика недоступна, трафик чтения автоматически возвращается на **Primary**.
* **Защита транзакций и идемпотентность (`TaskService`, `TaskRepository`):**
  * Создание задачи и запись ключа в `idempotency_keys` выполняются в одной транзакции; гонка по `Idempotency-Key` перехватывается по `DuplicateKeyException` и возвращает сохранённый ответ.
  * Обновления используют оптимистическую блокировку (`WHERE id = ? AND user_id = ? AND version = ?`), при `0` затронутых строк возвращается `409 Conflict`.
  * Конфликты сериализации (`40001`) и дедлоки (`40P01`) автоматически повторяются (до 3 попыток с задержкой).

---

## 2. Ответы на 6 вопросов для защиты SIS #3 (Лекция 7)

1. **Which wall are we at?**  
   Профиль нагрузки из SIS #1 — **80% чтение / 20% запись** (`4 800` read RPS и `1 200` write RPS в пике). Основное узкое место без тюнинга — **CPU/I/O на чтениях** (`Seq Scan` + внешняя сортировка) и **стоимость соединений** при масштабировании подов.
2. **What are RPO and RTO?**  
   Используется асинхронная репликация (`synchronous_commit = on` локально на primary, async на replica): **RPO ≤ 100 мс** (возможная потеря незареплицированного хвоста WAL при внезапном отказе Primary), **RTO ≈ 10–30 с** (время детекта отказа и промоута реплики). При переключении на `synchronous_commit = remote_write` RPO становится `0` ценой `+1 RTT` на каждую запись.
3. **Which reads tolerate lag?**  
   Асинхронный лаг терпит выборка общих списков задач (`GET /api/v1/tasks`) для пользователей, которые **не** выполняли запись в последние 3 секунды. Все чтения сразу после записи того же пользователя (*read-your-own-writes*) и операции обновления всегда идут на Primary.
4. **Is lag monitored and acted on?**  
   Да: `ReplicaLagMonitor` периодически читает `pg_last_xact_replay_timestamp()` на реплике и при превышении порога `1000 ms` (или недоступности реплики) переключает `ReplicationRoutingDataSource` на Primary. Состояние доступно через `GET /api/v1/db/status`.
5. **Does the partition key prune?**  
   Таблица `tasks` партиционирована по `RANGE (created_at)` по месяцам (`tasks_2026_09` .. `tasks_2026_12` + `tasks_default`). При передаче `createdFrom` / `createdTo` в `GET /api/v1/tasks` планировщик выполняет **Partition Pruning** и сканирует только нужную месячную партицию.
6. **Do `pods × pool` fit?**  
   По закону Литтла для пика в БД ($1\,440\text{ RPS} \times 5\text{ мс} \approx 7.2$ активных соединений) задан размер пула **HikariCP = 15 (primary) / 20 (replica)** на инстанс с `connection-timeout = 1000 ms` (fail-fast). При `4` инстансах из SIS #1 суммарно открыто `4 × 15 = 60` клиентских соединений к `PgBouncer`, а PgBouncer мультиплексирует их в `20` реальных серверных бэкендов PostgreSQL — что с большим запасом укладывается в `max_connections = 100` (и потолок `cores * 2 + spindles`).

---

## 3. Инструкция по воспроизведению замеров «До / После»

### Шаг 1. Запуск PostgreSQL Primary, Replica и PgBouncer
```powershell
cd D:\KBTU\highload\backend_highload\sis3_database
docker compose up -d
```

### Шаг 2. Замер «ДО» (Baseline: без индексов, партиций и реплики/PgBouncer)
1. Применить неиндексированную схему и залить 500 000 задач:
   ```powershell
   Get-Content .\sql\01_schema_baseline.sql | docker exec -i sis3-pg-primary psql -U taskuser -d tasktracker
   Get-Content .\sql\03_seed_data.sql | docker exec -i sis3-pg-primary psql -U taskuser -d tasktracker
   ```
2. Зафиксировать «плохой» план `EXPLAIN (ANALYZE, BUFFERS)`:
   ```powershell
   Get-Content .\sql\04_explain_queries.sql | docker exec -i sis3-pg-primary psql -U taskuser -d tasktracker
   ```
3. Запустить приложение напрямую к Primary без реплики и PgBouncer:
   ```powershell
   $env:JAVA_HOME = "C:\Users\kalma\.jdks\ms-21.0.13.0.2"
   $env:DB_PRIMARY_URL = "jdbc:postgresql://localhost:5434/tasktracker"
   .\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--app.db.routing.enabled=false"
   ```
4. В другом окне запустить нагрузку (`DbLoadBenchmark` или `k6 run .\loadtest\k6_tasks.js`):
   ```powershell
   $env:JAVA_HOME = "C:\Users\kalma\.jdks\ms-21.0.13.0.2"
   .\mvnw.cmd test-compile exec:java "-Dexec.mainClass=kz.tasktracker.benchmark.DbLoadBenchmark"
   ```

### Шаг 3. Замер «ПОСЛЕ» (Tuned: Partitioning + Covering/Partial Indexes + Replica + PgBouncer)
1. Применить оптимизированную схему и залить те же 500 000 задач:
   ```powershell
   Get-Content .\sql\02_schema_tuned.sql | docker exec -i sis3-pg-primary psql -U taskuser -d tasktracker
   Get-Content .\sql\03_seed_data.sql | docker exec -i sis3-pg-primary psql -U taskuser -d tasktracker
   ```
2. Снять «хороший» план `EXPLAIN (ANALYZE, BUFFERS)` (убедиться в `Partition Pruning` и `Index Only Scan`):
   ```powershell
   Get-Content .\sql\04_explain_queries.sql | docker exec -i sis3-pg-primary psql -U taskuser -d tasktracker
   ```
3. Запустить приложение в штатном режиме (через PgBouncer `:6432` / `:6433` и роутинг на реплику) и повторить бенчмарк:
   ```powershell
   $env:JAVA_HOME = "C:\Users\kalma\.jdks\ms-21.0.13.0.2"
   .\mvnw.cmd spring-boot:run
   ```

---

## 4. Результаты замеров «До / После» (500 000 задач, 2 000 HTTP-запросов, 32 потока, 80% чтение / 20% запись)

### 4.1. Сравнение планов `EXPLAIN (ANALYZE, BUFFERS)`

**Горячий запрос `GET /api/v1/tasks` (пользователь, статус, диапазон `created_at`, keyset-курсор, `LIMIT 20`):**

* **До (`01_schema_baseline.sql` — без индексов и партиций):**
  ```text
  Limit  (cost=15299.44..15299.45 rows=1 width=60) (actual time=27.782..31.724 rows=1 loops=1)
    Buffers: shared hit=9097
    ->  Sort  (Sort Key: deadline, id; Sort Method: quicksort Memory: 25kB)
          ->  Gather (Workers Planned: 2, Workers Launched: 2)
                ->  Parallel Seq Scan on tasks (Rows Removed by Filter: 166666)
  Planning Time: 3.212 ms   Execution Time: 31.905 ms
  ```
* **После (`02_schema_tuned.sql` — месячное партиционирование + покрывающий индекс с `INCLUDE`):**
  ```text
  Limit  (cost=0.42..4.45 rows=1 width=60) (actual time=0.117..0.119 rows=1 loops=1)
    Buffers: shared hit=7
    ->  Index Only Scan using tasks_2026_11_user_id_status_deadline_id_title_priority_ver_idx on tasks_2026_11 tasks
          Heap Fetches: 0
          Buffers: shared hit=7
  Planning Time: 2.865 ms   Execution Time: 0.237 ms
  ```
  * **Эффект:** время выполнения SQL упало с `31.905 ms` до `0.237 ms` (**134×**), число прочитанных страниц (`shared hit`) снизилось с `9 097` до `7` (**1 300×**), сработал **Partition Pruning** (сканируется только `tasks_2026_11`) и **Index Only Scan** (`Heap Fetches: 0`).
* **Запрос активных задач (`status IN (1, 2) ORDER BY deadline LIMIT 20`):** с `28.904 ms` (`9 171` buffers, `Parallel Seq Scan`) до `0.341 ms` (`19` buffers, `Index Only Scan`, `Heap Fetches: 0`).

### 4.2. Итоговая таблица нагрузочного теста (`DbLoadBenchmark`)

| Конфигурация | Throughput (req/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Что изменилось и почему |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **1. Before (Baseline, direct PG `:5434`, no indexes)** | **68.9** | 461.47 | **441.43** | **784.89** | **978.77** | `Parallel Seq Scan` по 500k строк + `Sort` на каждый `GET /tasks`, 9k+ страниц на запрос |
| **2. + Covering/Partial Indexes + Monthly Partitioning (direct PG `:5434`)** | **464.6** | 67.90 | **58.77** | **144.24** | **210.14** | **+6.7× RPS, −7.5× p50, −4.7× p99**: Partition pruning + `Index Only Scan` (`7` buffers). Цена: обновление 2 доп. B-Tree индексов на `INSERT` |
| **3. + Read Replica Routing + PgBouncer (`transaction`, `:6432/:6433`)** | **510.6** | 61.36 | **41.70** | **191.25** | **291.95** | **+7.4× RPS, −10.6× p50**: `3 159` `idx_scan` ушло на реплику и только `14` на мастер (окно RYOW 3с), `replay_lag ≈ 2.3 ms`. Небольшой рост `p99` объясняется конкуренцией 4 контейнеров за CPU на одном хосте и дополнительным локальным хопом через PgBouncer |

### 4.3. Проверка разгрузки Primary и работы PgBouncer
* Счётчики `pg_stat_user_indexes` после прогона Stage 3: `primary_idx_scans = 14` (только чтения в 3-секундном окне *read-your-own-writes*), `replica_idx_scans = 3 159` — **99.5% индексных чтений обслужено репликой**.
* По `GET /api/v1/db/status`: `replicaHealthy = true`, `replicaEligible = true`, `replicaLagMs = 0` (`replay_lag ≈ 2.3 ms` под нагрузкой). При прямом подключении к Primary пул HikariCP держит `15` backend-процессов в Postgres, а при простое через PgBouncer (`MIN_POOL_SIZE=5`) в PostgreSQL удерживается всего `5` реальных серверных бэкендов при тех же клиентских подключениях.

---

## 5. Запуск модульных тестов
```powershell
$env:JAVA_HOME = "C:\Users\kalma\.jdks\ms-21.0.13.0.2"
.\mvnw.cmd test
```

---

## 6. AI Disclosure
В соответствии с академической политикой курса (Level D): генеративный ИИ использовался для генерации шаблонного кода Spring Boot (`ReplicationRoutingDataSource`, `TaskRepository`, `TaskController`), конфигурации Docker Compose для связки PostgreSQL Primary/Replica/PgBouncer и SQL-скриптов заполнения тестовых данных. Все архитектурные параметры (размер пулов, таймауты, индексы, стратегия партиционирования и логика read-your-own-writes) выбраны и проверены автором.
