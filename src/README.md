# КТМ backend: solution `src/Ktm`

## 1. Назначение

КТМ - система мониторинга показателей производственной деятельности: сбор, нормализация и интерпретация данных о работе
персонала предприятия из СКУД, видеоаналитики и 1С:ДО (требования - `docs/`). Система выдаёт сигналы, решения принимает
человек; автоматических санкций нет (`docs/01-цели-и-принципы.md`).

Solution содержит публичный REST API `Ktm.Api` для фронтенда `ktm_revisor` и фоновые сервисы.
Аутентификация, управление доступом, справочник сотрудников и журнал административных действий API
описаны в [разделе 10](#10-аутентификация-и-управление-доступом-api).

Сервис **Data Saver** надёжно принимает поток событий в журнал:

```
адаптеры источников -> Kafka ktm.events.raw.<source> -> Data Saver -> PostgreSQL + TimescaleDB, таблица ktm.events
                                                  |-> ktm.events.rejected (Kafka): не прошедшие проверку формата и подпавшие под правила отбраковки
                                                  '-> ktm.event_corrections: ссылки корректировок на исходные события
                              правила отбраковки: таблица ktm.rejection_rules (читается опросом, только SELECT)
```

- читает настроенные `ktm.events.raw.<source>`, проверяет сообщение по `docs/api/kafka-event.schema.json`, затем по правилам отбраковки из таблицы
  `ktm.rejection_rules` (раздел 7), пишет пачками;
- offset коммитится только после COMMIT в БД; идемпотентность гарантирует уникальный ключ
  `(source, source_event_id, occurred_at)`, а не код (`ON CONFLICT DO NOTHING`);
- журнал неизменяем: сервис работает под ролью `ktm_app` (`SELECT, INSERT`), корректировки - отдельными записями;
- недоступность БД или Kafka не теряет данные: пачка повторяется с нарастающей паузой, партиции стоят на паузе.

Фронтенд `ktm_revisor` находится в отдельном репозитории. Binding привязывает события к сотрудникам,
а Interpretation пока представлен каркасом. Запуск Binding описан в [разделе 9](#9-локальный-контур-ядра).
Правила контроля качества данных описаны в разделе 7.

Все пять временных колонок журнала после `V005` имеют тип `timestamp without time zone` и содержат
UTC (ADR-0007). Data Saver нормализует `DateTimeOffset` в UTC и отправляет через Npgsql `Timestamp`
с `DateTimeKind.Unspecified`; при чтении этим значениям явно назначается `DateTimeKind.Utc`.
SQL-клиент видит UTC-значение без пересчёта по своему часовому поясу. Соединения Data Saver дополнительно
устанавливают `TimeZone=UTC` для совместимости SQL-преобразований. Переход с прежнего `timestamptz`
выполняет `V005` через `AT TIME ZONE 'UTC'`; старые миграции не меняются. Перед обновлением остановите
писателей и выполните миграции; на непустом журнале предусмотрите окно обслуживания и место для
распаковки и переписывания чанков (подробно — `db/README.md`). Контракты API и Kafka остаются UTC с `Z`.

## 2. Контекст системы

Верхний уровень: пунктиром показано то, что находится вне этого solution.

```mermaid
flowchart LR
    subgraph SRC[Источники событий: адаптеры вне solution]
        SKUD[СКУД<br/>source skud]
        CV[Видеоаналитика<br/>source cv]
        DO[1С:ДО<br/>source 1c-do]
    end

    K[(Kafka<br/>ktm.events.raw.source<br/>ktm.events.rejected)]

    subgraph THIS[Этот solution]
        DS[Data Saver]
    end

    subgraph DB[PostgreSQL + TimescaleDB]
        EV[(ktm.events)]
        COR[(ktm.event_corrections)]
    end

    SKUD -.-> K
    CV -.-> K
    DO -.-> K
    K -->|ktm.events.raw.source| DS
    DS -->|не прошли формат или сработало правило: ktm.events.rejected| K
    DS -->|пачками, идемпотентно| EV
    DS --> COR
    RR[(ktm.rejection_rules)] -->|опрос, SELECT| DS
```

Формат сообщения источников - `docs/api/kafka-event.schema.json`.

## 3. Схема модулей

Зависимости направлены в сторону `Core`; `Core` не ссылается на Confluent.Kafka, Npgsql и ASP.NET (ADR-0001).

```mermaid
flowchart TB
    subgraph EXT[Внешние системы]
        K[(Kafka<br/>ktm.events.raw.source<br/>ktm.events.rejected)]
        PG[(PostgreSQL + TimescaleDB<br/>ktm.events, ktm.event_corrections)]
    end

    subgraph HOST[Ktm.HostedServices: Host]
        W[DataSaverWorker]
        RS[RuleRefreshService]
        H[Health: /health/live, /health/ready]
        CFG[DataSaverOptions: DataSaver__*]
    end

    subgraph INFRA[Ktm.DataSaver.Infrastructure: адаптеры]
        KS[KafkaMessageSource]
        KC[KafkaOffsetCommitter]
        KR[KafkaRejectionPublisher]
        NS[NpgsqlEventStore]
        NR[NpgsqlRuleSource]
        OBS[Observability: метрики, логи]
    end

    subgraph CORE[Ktm.DataSaver.Application: домен и порты]
        LOOP[IngestionLoop]
        BT[Batcher + OffsetTracker]
        PIPE[IngestionPipeline:<br/>FormatStage -> EventValidationStage C5<br/>-> RuleRejectionStage]
        RES[BackoffPolicy, WriteErrorClassifier]
        PORTS{{Порты: IMessageSource, IEventStore,<br/>IRejectionPublisher, IOffsetCommitter,<br/>IEventValidator, IWriteFailureHandler,<br/>IRuleSource, IRuleChangeSignal}}
    end

    W --> LOOP
    H --> LOOP
    CFG --> W
    HOST --> INFRA
    INFRA --> CORE
    LOOP --> BT
    LOOP --> PIPE
    LOOP --> RES
    LOOP --> PORTS
    KS -. реализует .-> PORTS
    KC -. реализует .-> PORTS
    KR -. реализует .-> PORTS
    NS -. реализует .-> PORTS
    NR -. реализует .-> PORTS
    KS <--> K
    KC --> K
    KR --> K
    NS --> PG
    NR --> PG
```

Путь одной пачки (`IngestionLoop`):

```mermaid
flowchart LR
    A[poll: Consume<br/>PollIntervalMs] --> B[Batcher<br/>500 сообщений или 1 с<br/>от первого]
    B --> C[Pipeline:<br/>формат, C5, правила]
    C -->|принято| D[запись в БД<br/>одна транзакция,<br/>ON CONFLICT DO NOTHING]
    C -->|отбраковано| E[публикация в<br/>ktm.events.rejected]
    D --> F[commit offset+1<br/>по партициям]
    E --> F
    D -. сбой: Pause, backoff,<br/>повтор той же пачки .-> D
    E -. сбой: повтор .-> E
```

Порядок строгий: запись в БД, публикация отбракованных, затем commit. Commit offset учитывает все сообщения пачки,
включая отбракованные.

| Проект | Модуль | Роль |
|---|---|---|
| `Ktm.DataSaver.Application` | `Model`, `Decoding` | `ParsedEvent`, `ConsumedMessage`; `EventDecoder`: JSON -> событие, проверка схемы, UTC-микросекунды, причины отбраковки (`malformed_json`, `unknown_schema_version`, `invalid_schema`) |
| | `Pipeline` | стадии `Accept`/`Reject`, `FormatStage`, порты `IEventValidator` (C5) и `IWriteFailureHandler` (C6) |
| | `Rules` | движок правил отбраковки: `RuleDefinition`, язык условий (реестр операторов, `FieldPath`, `ConditionCompiler`), `RuleSnapshot`, `RuleRejectionStage`, порты `IRuleSource` и `IRuleChangeSignal` |
| | `Batching` | `Batcher` (размер или время), `OffsetTracker` |
| | `Resilience` | `BackoffPolicy`, `WriteErrorClassifier` (временная / конфигурационная / данные) |
| | `Ingestion` | `IngestionLoop`, порты источника, хранилища, публикации, commit, `ISourceTrustProvider`, `IAdminNotifier` |
| `Ktm.DataSaver.Infrastructure` | `Kafka` | consumer, producer `rejected` (идемпотентный, `acks=all`), commit, обработка фатальных ошибок, троттлинг логов librdkafka |
| | `Postgres` | `NpgsqlEventStore` (пакетная запись, корректировки), `NpgsqlRuleSource` (чтение таблицы правил), `PostgresOptions`, `EnvironmentSourceTrustProvider` |
| | `Observability` | метрики `System.Diagnostics.Metrics` (meter `Ktm.DataSaver`), декораторы портов, `LoggingAdminNotifier` |
| `Ktm.HostedServices` | Host | composition root, `DataSaverWorker`, `RuleRefreshService` (первая загрузка и опрос таблицы правил; расположение в Host, а не в Infrastructure - решение лида: сервис использует internal `StartupErrors` и сопрягается с `DataSaverWorker`), опции `DataSaver__*` с проверкой при старте, health (Kestrel), коды выхода |
| `Ktm.DataSaver.Tests` | unit | Core и host на fake-портах |
| `Ktm.DataSaver.IntegrationTests` | интеграционные | Testcontainers: `apache/kafka` и `timescale/timescaledb` pg16; приёмочные, `Long`, `Perf` |
| `Ktm.Api` | Identity и Directory | HTTP API входа, управления пользователями и ролями, справочника сотрудников и аудита |

Вне solution, но нужное для запуска: `db/` (SQL-миграции, ADR-0004), `deploy/data-saver/` (compose), `Dockerfile` в корне.

## 4. Настройки

Все настройки - переменные окружения `DataSaver__<Секция>__<Имя>`; значения по умолчанию заданы в классах options и
проверяются при старте. Ошибка - отказ запуска с сообщением, где названа переменная (значения секретов в него не входят).
Источник: `Ktm.HostedServices/Configuration/DataSaverOptions.cs`, `Ktm.DataSaver.Infrastructure/Kafka/KafkaOptions.cs`,
`Ktm.DataSaver.Infrastructure/Postgres/PostgresOptions.cs`; шаблон - `deploy/data-saver/.env.example`.

Секреты (пароли БД и SASL) задаются **файлом** (`*PasswordFile`, в compose - Docker secret); параметры `Password` и
`PasswordFile` взаимоисключающие. Завершающий перевод строки в файле отбрасывается.

**Обязательные**

| Переменная | Ограничения |
|---|---|
| `DataSaver__Kafka__BootstrapServers` | не пусто |
| `DataSaver__Postgres__Host` | не пусто |
| `DataSaver__Postgres__Database` | не пусто |
| `DataSaver__Postgres__Username` | не пусто (роль `ktm_app`) |
| `DataSaver__Postgres__PasswordFile` или `DataSaver__Postgres__Password` | ровно один из двух; файл должен читаться и быть непустым |

**Kafka**

| Переменная | По умолчанию | Назначение | Ограничения |
|---|---|---|---|
| `DataSaver__Kafka__Topic` | `ktm.events.raw` | входной топик или regex с `^`; в развёртывании указать топик источника, например `ktm.events.raw.skud` | не пусто |
| `DataSaver__Kafka__RejectedTopic` | `ktm.events.rejected` | топик отбракованных | не пусто |
| `DataSaver__Kafka__DlqTopic` | `ktm.events.dlq` | топик сообщений, которые не удалось обработать (раздел 8) | не пусто |
| `DataSaver__Kafka__GroupId` | `ktm-data-saver` | группа потребителей | не пусто |
| `DataSaver__Kafka__ClientId` | не задан | `client.id` | |
| `DataSaver__Kafka__GroupInstanceId` | не задан | `group.instance.id` (static membership) | уникален на реплику |
| `DataSaver__Kafka__SessionTimeoutMs` | `45000` | session timeout группы | >= 1 |
| `DataSaver__Kafka__ProducerMessageTimeoutMs` | `30000` | предел подтверждения публикации в `rejected` | >= 1; входит в правило `LiveStaleSeconds` |
| `DataSaver__Kafka__SecurityProtocol` | не задан (по умолчанию клиента) | протокол | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `DataSaver__Kafka__SaslMechanism` | не задан | механизм SASL | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `GSSAPI`, `OAUTHBEARER` |
| `DataSaver__Kafka__SaslUsername` | не задан | пользователь SASL | |
| `DataSaver__Kafka__SaslPasswordFile` / `SaslPassword` | не задан | пароль SASL | взаимоисключающие; предпочтителен файл |

Зафиксировано в коде и не настраивается: `earliest` при отсутствии offset группы, автокоммит выключен, `cooperative-sticky`,
producer `rejected` идемпотентный с `acks=all`.

**PostgreSQL**

| Переменная | По умолчанию | Назначение | Ограничения |
|---|---|---|---|
| `DataSaver__Postgres__Port` | `5432` | порт | 1..65535 |
| `DataSaver__Postgres__SslMode` | `Require` | шифрование канала | `Disable`, `Prefer`, `Require`, `VerifyCA`, `VerifyFull`; `Disable` - только для разработки |
| `DataSaver__Postgres__CommandTimeoutSeconds` | `10` | предел одной команды (запись пачки - три обращения) | >= 1 |
| `DataSaver__Postgres__ConnectTimeoutSeconds` | `15` | предел подключения | >= 1 |
| `DataSaver__Postgres__MinPoolSize` | `1` | минимум пула | `0 <= Min <= Max` |
| `DataSaver__Postgres__MaxPoolSize` | `10` | максимум пула | >= 1 |
| `DataSaver__Postgres__KeepAliveSeconds` | `30` | keepalive | >= 0 |

**Приём, повторы, остановка, health**

| Переменная | По умолчанию | Назначение | Ограничения |
|---|---|---|---|
| `DataSaver__PollIntervalMs` | `500` | предел ожидания одного Consume | >= 1 |
| `DataSaver__Batch__MaxSize` | `500` | пачка закрывается по размеру... | >= 1 |
| `DataSaver__Batch__MaxWaitMs` | `1000` | ...или по времени от первого сообщения | >= 1 |
| `DataSaver__Backoff__InitialMs` | `1000` | первая пауза повтора при сбое записи | >= 1 |
| `DataSaver__Backoff__MaxMs` | `30000` | потолок паузы | >= `InitialMs` |
| `DataSaver__Backoff__Multiplier` | `2.0` | множитель | >= 1 |
| `DataSaver__Backoff__JitterFraction` | `0.2` | доля джиттера | 0..1 |
| `DataSaver__Shutdown__TimeoutSeconds` | `30` | предел дописывания пачки от сигнала остановки | >= 1; `stop_grace_period` в compose >= значение + 5 с (сейчас 40 с) |
| `DataSaver__Health__Port` | `8080` | порт health-эндпоинтов | 1..65535 |
| `DataSaver__Health__LiveStaleSeconds` | `60` | через сколько без отметки цикла liveness = 503 | >= 1 и **строго больше** `max(ceil(PollIntervalMs / 1000), Postgres__ConnectTimeoutSeconds + 3 * Postgres__CommandTimeoutSeconds, ceil(Kafka__ProducerMessageTimeoutMs / 1000))`, иначе отказ запуска |

С умолчаниями правило выполняется: `max(1, 15 + 3 * 10, 30) = 45 < 60`.

**Правила отбраковки** (раздел 7)

| Переменная | По умолчанию | Назначение | Ограничения |
|---|---|---|---|
| `DataSaver__Rules__Enabled` | `true` | `false` - ни стадия, ни загрузчик правил не регистрируются, таблица не читается, остальные `Rules__*` не проверяются (аварийное отключение, нужен перезапуск) | `true`/`false` |
| `DataSaver__Rules__RefreshIntervalSeconds` | `60` | период опроса таблицы правил | целое 5..3600 |
| `DataSaver__Rules__MaxRules` | `500` | предел числа применяемых правил (успешно скомпилированных включённых); лишние не применяются, Error на каждое | целое >= 1, верхней границы нет |
| `DataSaver__Rules__RegexTimeoutMs` | `200` | предел времени одного совпадения `regex`, мс; превышение отбраковывает сообщение с кодом `rule_eval_timeout` | целое 1..1000 |
| `DataSaver__Rules__MaxRegexNodes` | `64` | предел числа узлов `regex` в наборе применяемых правил; правило, на котором он исчерпан, не применяется | целое 1..1000 |

**dlq, повторная обработка, admin** (раздел 8; сверено с `DlqOptions`, `ReprocessOptions`, `AdminOptions`; неверное значение - отказ запуска, код 78, сообщение называет переменную)

| Переменная | По умолчанию | Назначение | Ограничения |
|---|---|---|---|
| `DataSaver__Dlq__Enabled` | `true` | `false` - аварийный возврат: повтор без предела, в `dlq` ничего не уходит (нужен перезапуск) | `true`/`false` |
| `DataSaver__Dlq__MaxAttempts` | `3` | число неудачных попыток обработки сообщения до `dlq` | целое 1..20 |
| `DataSaver__Dlq__BreakerThreshold` | `20` | сколько подряд ушедших в `dlq` без успешной записи открывают предохранитель | целое 1..10000 |
| `DataSaver__Reprocess__MaxRatePerSecond` | `200` | скорость повторной обработки, если запрос не задал `maxRate`, соб/с | целое 1..`MaxRateLimit` |
| `DataSaver__Reprocess__MaxRateLimit` | `400` | жёсткий предел `maxRate` в запросе (выше - `400`) | целое 1..10000 |
| `DataSaver__Reprocess__MaxUnavailableSeconds` | `600` | сколько задача ждёт недоступную БД до `Failed` (`db_unavailable`) | целое 1..86400 |
| `DataSaver__Admin__SwaggerEnabled` | `true` | Swagger UI `/admin/swagger` и документ `/admin/openapi/v1.json` | `true`/`false` |

**Коэффициенты доверия источников** (задаются переменными окружения, применяются после перезапуска)

| Переменная | По умолчанию | Назначение | Ограничения |
|---|---|---|---|
| `DataSaver__Trust__Default` | `100` | коэффициент по умолчанию | целое 0..100 |
| `DataSaver__Trust__Source__<source>` | - | переопределение для источника, например `...__skud=80` | целое 0..100; имя `<source>` не проверяется, опечатка молча игнорируется |

**Коды выхода процесса**

| Код | Когда |
|---|---|
| `0` | штатная остановка по SIGTERM |
| `70` | фатальная ошибка клиента Kafka |
| `1` | ошибка цикла приёма (лог `Critical`) |
| `78` | ошибка конфигурации: одна строка в stderr с именем настройки; рестарт её не лечит. Для правил: неверное `DataSaver__Rules__*`, а на первой загрузке - нет таблицы `ktm.rejection_rules` (`42P01`, не накатана `V002`) или нет `SELECT` у `ktm_app` (`42501`) |

## 5. Сборка, тесты, запуск

```bash
dotnet build src/Ktm/Ktm.sln
```

Unit и быстрые интеграционные тесты (интеграционным нужен запущенный Docker):

```bash
dotnet test src/Ktm/Ktm.sln --filter "Category!=Long&Category!=Perf"
```

- `Long` - длительные сценарии (остановка БД на 2 минуты, остановка брокера): `--filter "Category=Long"`.
- `Perf` - замер пропускной способности; без параметров `KTM_PERF_*` пропускается. Команды и параметры - в протоколе
  `docs/test-protocols/data-saver-throughput.md`, п. 7.
- Фильтр по умолчанию для `Long` не задан: без `--filter` он запускается вместе с остальными.

Запуск (каталог `deploy/data-saver`; подробности, права файла секрета и остановка - в руководстве):

```bash
cp .env.example .env            # подставить Kafka, хост и базу БД
mkdir -p secrets && printf '%s' '<пароль ktm_app>' > secrets/ktm_app_password
sudo chown 1654:1654 secrets/ktm_app_password && chmod 0400 secrets/ktm_app_password
docker compose up -d --build    # образ собирается из корня репозитория: нужен docs/api
```

Предусловия: БД создана по `db/README.md` (роли, схема `ktm`, миграции `db/migrations/V*.sql`, включая `V002` с таблицей
правил отбраковки; сервис схему не создаёт), топики Kafka созданы заранее.

Health (порт `DataSaver__Health__Port`, внутренняя сеть, без аутентификации):

- `GET /health/live` - 200, пока цикл приёма отмечается; 503 `loop_stalled` или `consumer_fatal_error`. Недоступность БД и
  Kafka liveness не роняет. На него направлен healthcheck контейнера.
- `GET /health/ready` - 200, если выполнена первая загрузка правил (пустая таблица - успех), consumer получил партиции, цикл не
  в `Degraded`, брокер и БД отвечают; иначе 503 с одним из кодов `no_partitions_assigned`, `ingestion_degraded`,
  `broker_unavailable`, `database_unavailable`, а до первой загрузки правил - `rules_not_loaded` (проверяется первым; при этом
  `/health/live` остаётся 200). При `DataSaver__Rules__Enabled=false` `rules_not_loaded` не возникает.

Статус `healthy` в `docker compose ps` готовность не подтверждает: смотрите `/health/ready`.

## 6. Документы

- `docs/adr/0001-backend-stack.md` - стек, структура solution, конфигурация, тесты;
- `docs/adr/0002-data-saver-ingestion.md` - пачки, идемпотентность, offset, сбои, настройки (D-11);
- `docs/adr/0003-data-saver-validation-pipeline.md` - конвейер стадий и точка расширения под правила;
- `docs/adr/0004-db-migrations.md` - миграции SQL-скриптами;
- `docs/adr/0005-data-saver-rules-engine.md` - движок правил отбраковки (таблица правил, язык условий, опрос, контракт `rejected`, метрики);
- `docs/adr/0006-data-saver-dlq-and-reprocessing.md` - `ktm.events.dlq`, бюджет попыток, изоляция ядовитого сообщения, повторная обработка и admin-API;
- `docs/manuals/rules-engine.md` - правила отбраковки для администратора: столбцы, синтаксис условий, SQL-команды, примеры;
- `docs/api/rejection-condition.schema.json` - JSON Schema поля `condition` правила;
- `docs/api/kafka-event-format.md`, `docs/api/kafka-event.schema.json` - формат сообщения;
- `docs/design/Схема_БД_ER.md`, `db/README.md` - схема журнала и порядок применения;
- `docs/manuals/data-saver.md` - руководство по эксплуатации;
- `docs/test-protocols/data-saver-throughput.md` - протокол замера пропускной способности;
- `docs/test-protocols/data-saver-scenario-coverage.md` - сверка сценариев спеков с тестами;
- `openspec/changes/add-data-saver-core/` - proposal, design, specs, tasks;
- `openspec/changes/add-data-saver-rules-engine/` - то же для движка правил отбраковки;
- `openspec/changes/add-data-saver-dlq-reprocessing/` - то же для `dlq` и повторной обработки.

## 7. Правила отбраковки

Стадия `RuleRejectionStage` (`Ktm.DataSaver.Application/Rules`) стоит в конвейере после проверки формата и C5. Для сообщения она
вычисляет включённые правила его источника и общие (`source = '*'`) из таблицы `ktm.rejection_rules` в порядке `priority`, затем
`rule_id`; сработало первое - событие не пишется в `ktm.events`, а публикуется в `ktm.events.rejected` с исходным телом и
заголовками `ktm-reject-reason` (= код правила), `ktm-reject-rule-id`, `ktm-reject-rule-name`, `ktm-reject-rule-version`,
`ktm-reject-detail`; в лог - `Warning`. Правила не знают сотрудников, ролей, смен и оценок: только поля самого сообщения.

- **Хранилище и права.** Таблица создаётся миграцией `V002`, выключенные примеры - `V003` и `V004` (с `regex`). Сервис (`ktm_app`) правила только
  читает; менять их может `ktm_migrator` либо выданная администратором роль. Аудита изменений нет (временное отступление от
  `docs/04-ролевая-модель.md` п. 4.2/4.4, принято лидом).
- **Язык условий.** JSON в нотации JsonLogic: `and`, `or`, `!`, `==`, `!=`, `<`, `<=`, `>`, `>=`, `var` с точечным путём, диапазон -
  трёхаргументный `<=` с включительными границами. Вычислитель собственный и строгий: типы не приводятся, отсутствующее поле не
  срабатывает (кроме `!=` как отрицания `==`). Операторы регистрируются в реестре. Регулярное выражение -
  `{"regex": [{"var": "путь"}, "шаблон"]}`: частичное совпадение, только строка-поле, движок `NonBacktracking` (время линейно по длине
  значения; без просмотра вперёд/назад, обратных ссылок, атомарных групп, условных конструкций), без учёта регистра - `(?i)` в шаблоне;
  шаблон 1..512 символов, до 8 `regex`-узлов в правиле и до `MaxRegexNodes` в наборе. Превышение `RegexTimeoutMs` отбраковывает сообщение с
  системным кодом `rule_eval_timeout` (в обеих формах правила, с `!` и без); этот код правилам запрещён (проверяет сервис, не БД). `in`,
  «пусто/заполнено» и сравнение `==`/`in` без учёта регистра отложены.
- **Загрузка.** Первая загрузка выполняется до чтения Kafka: `Consume` и commit до неё не вызываются; подписка ленивая (решено, реализовано): consumer
  создаётся и подписывается после первой успешной загрузки. БД недоступна - повтор с backoff, сервис не
  готов; нет таблицы или прав - код 78. Затем опрос раз в `RefreshIntervalSeconds` (60 с по умолчанию). Замена набора атомарна; при сбое чтения действует
  последний валидный набор; ошибочное правило выпадает одно, остальные работают. Перечитывание «по команде» не реализовано.
- **Метрики** (meter `Ktm.DataSaver`): `ktm.datasaver.rules.rejected{source,rule_id}`, `rules.active`, `rules.invalid`,
  `rules.reloads{result,trigger}` (`trigger`: `startup`/`timer`; `signal` зарезервирован, сейчас не выдаётся), `rules.snapshot_age`;
  для правила `messages.rejected{reason="rule_matched"}`; `rules.eval_errors{kind="regex_timeout",rule_id}` - на каждый таймаут `regex`
  (для него `messages.rejected{reason="rule_eval_timeout"}`, Warning не чаще раза в 10 минут на правило). `rules.active` - применяемые правила (включённые и без ошибок).
- **Настройки** - таблица в разделе 4. `DataSaver__Rules__Enabled=false` отключает правила без пересборки (нужен перезапуск процесса).

Описание для администратора и примеры - `docs/manuals/rules-engine.md`; эксплуатация - `docs/manuals/data-saver.md`, п. 11.

## 8. Повторная обработка и DLQ

Решения - `docs/adr/0006-data-saver-dlq-and-reprocessing.md`; регламент оператора - `docs/manuals/data-saver.md`, п. 12. Примеры сверяются с контрактом `docs/api/data-saver-admin.openapi.json`; команды `curl` **не проверены выполнением**. Тестирование admin API и UI исключено из приёмки решением пользователя.
Размер пачки и число попыток задачи берутся из тех же настроек, что у рабочего цикла (`DataSaver__Batch__MaxSize`, `DataSaver__Dlq__MaxAttempts`); отдельных настроек у них нет.

### 8.1. `rejected` и `dlq`

- `ktm.events.rejected` - **данные плохие**: не JSON, не по схеме, отказ C5 или правила. Решение о данных принято, попыток нет, заголовки `ktm-reject-*`.
- `ktm.events.dlq` - **обработать сообщение не удалось**: после `DataSaver__Dlq__MaxAttempts` (3) попыток с паузой ошибка записи в БД (SQLSTATE `22xxx`, `23xxx`, ошибка значения параметра)
  либо неожиданное исключение стадии разбора, C5 или правил. Ядовитое сообщение изолируется (остальные сообщения пачки записываются), уходит в `dlq` с исходными ключом и телом,
  offset фиксируется после подтверждения брокера, партиция не блокируется. Заголовки `ktm-dlq-reason`, **`ktm-dlq-stage`** (`parse|validation|rules|write`),
  **`ktm-dlq-exception-type`** (тип исключения, без текста), `ktm-dlq-detail`, `ktm-dlq-attempts`, `ktm-dlq-failed-at`, `ktm-source-topic|partition|offset|timestamp`.
- Недоступность БД, сети, права - **не** `dlq`: повтор без предела, `ready = 503`.
- Предохранитель: `DataSaver__Dlq__BreakerThreshold` (20) сообщений подряд в `dlq` без успешной записи - `dlq` отключается, приём блокируется (повтор без предела, `Degraded`, Error-лог),
  `ktm.datasaver.dlq.breaker_open = 1`. Разблокировка - устранить причину или **перезапустить сервис** (состояние в памяти; сообщение уйдёт в `dlq` за `MaxAttempts` попыток).
  Ограничение: 20 и более стадийных ядовитых сообщений в одной пачке открывают предохранитель, даже если рядом есть валидные (ADR-0006 п. 2.3 п. 6).
- Метрики: `messages.dead_lettered{reason,stage}`, `write.isolations`, `dlq.breaker_open`, `retries{stage=dlq_publish}`; в лог - Error без тела и текста исключения.

### 8.2. Повторная обработка через admin-API

Маршруты повторной обработки требуют действующий access JWT с основной ролью `admin`. Получите `accessToken` через `POST /api/v1/auth/login` в KTM API. Без подходящего токена API возвращает `401` или `403`.
Сохраняйте доступ к `/admin` внутри доверенного контура и учитывайте это в настройках ingress, reverse proxy и публикации портов.

Задача асинхронная, одна одновременно, идёт в процессе сервиса, идемпотентна (повторный запуск: `written = 0`), ничего не публикует в топики и не коммитит offset. Адрес -
`http://<data-saver-host>:8080` (`DataSaver__Health__Port`).

```bash
BASE='http://data-saver-host:8080' # замените адрес на внутренний адрес сервиса
read -rs -p 'Access token администратора: ' KTM_DATA_SAVER_ADMIN_TOKEN

# dlq (после исправления причины)
curl -sS -i -X POST "$BASE/admin/v1/reprocessing/jobs" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN" -H 'Content-Type: application/json' -d '{"source":"dlq"}'

# rejected (например, после выключения правила), одна причина, не быстрее 100 соб/с
curl -sS -X POST "$BASE/admin/v1/reprocessing/jobs" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"source":"rejected","reason":"<reason_code>","maxRate":100}'

# raw за период [from, to) по Kafka-timestamp, UTC с Z, оба обязательны
curl -sS -X POST "$BASE/admin/v1/reprocessing/jobs" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"source":"raw","topic":"ktm.events.raw.skud","from":"2026-11-24T08:00:00Z","to":"2026-11-24T09:00:00Z"}'

curl -sS "$BASE/admin/v1/reprocessing/jobs/<id>" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN"
curl -sS "$BASE/admin/v1/reprocessing/jobs/<id>/report?limit=100&offset=0" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN"
curl -sS -i -X POST "$BASE/admin/v1/reprocessing/jobs/<id>/cancel" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN"
curl -sS "$BASE/admin/v1/reprocessing/jobs" -H "Authorization: Bearer $KTM_DATA_SAVER_ADMIN_TOKEN"
```

- Для `raw` выберите `topic`: `ktm.events.raw.skud`, `ktm.events.raw.cv` или `ktm.events.raw.1c-do`. При regex в `DataSaver__Kafka__Topic` поле обязательно; при конкретном имени прежний запрос без `topic` продолжает работать. Для `dlq` и `rejected` поле запрещено.
- `202` - задача принята (`Location`, `id` в теле); `400` - ProblemDetails с ошибками по полям (`errors`: неизвестный `source`, время без `Z`, `from >= to`, `raw` без `from`/`to`,
  `reason` для `raw` или длиннее 200 символов, `maxRate` вне `1..MaxRateLimit`, период раньше retention, тело не JSON - поле `body`); `409` - уже идёт другая задача (`activeJobId`);
  `503` - Kafka не ответила при открытии источника, задача не создана (повторите позже); `415` - не `application/json`. Отчёт до завершения - `409`, неизвестный `id` - `404`.
- Тело ответа задачи: `id`, `state`, `outcome`, `error{code}`, `parameters{source,from,to,reason,maxRate}`, `read`, `skippedByFilter`, `written`, `duplicates`, `rejectedAgain{код: число}`,
  `failedAgain`, `partitions[{topic,partition,startOffset,endOffset,nextOffset}]`, `totalMessages`, `estimatedRemainingSeconds`, `reportEntries`, `reportTruncated`, `createdAt`, `startedAt`, `finishedAt`.
  Список `GET /jobs` - `{ "items": [...] }`; отчёт - `{ "items": [{kind,topic,partition,offset,coordinatesFromHeaders,stage,code,exceptionType,sqlState}], "total", "limit", "offset", "truncated" }`.
- Запуск и отмена пишутся в лог структурной записью `Admin audit:` (`JobId`, `AtUtc`, `RemoteIp`, `RequestedBy` из необязательного заголовка `X-Requested-By` - до 64 печатных символов, параметры); итог задачи -
  записью `Reprocess job ... finished` с тем же `JobId` и счётчиками. Тел сообщений и запросов в логе нет. Примеры запросов - `docs/api/data-saver-admin.http`, описание - `docs/api/data-saver-admin.openapi.json`.
- `outcome`: `Succeeded`; `CompletedWithFailures` (часть сообщений снова не записана или отбракована - см. отчёт); `Failed` с `error.code` `db_unavailable|source_unavailable|internal`
  (запустить заново); `Cancelled`. Состояние задач в памяти: после перезапуска сервиса `id` не найден (`404`).
- Результат проверяется запросом к журналу: событие с нужными `source` и `source_event_id` есть в `ktm.events` ровно одно; в статусе `written`/`duplicates`.

### 8.3. Админка и Swagger

- `http://<data-saver-host>:8080/admin/ui/` - страница без внешних скриптов: запуск (источник, период в UTC, причина, скорость) с **подтверждением**, список задач,
  прогресс, отчёт, отмена. Меню строится по `GET /admin/v1/sections`.
- `/admin/swagger` и `/admin/openapi/v1.json` - описание API; отключаются `DataSaver__Admin__SwaggerEnabled=false`.
- Новый раздел админки: серверный класс `IAdminSection` + клиентский модуль `sections/<id>.js` и строка в `sections/index.js`; каркас не меняется
  (порядок - `docs/manuals/data-saver.md`, п. 12.6).


## 9. Локальный контур ядра

`Ktm.Api` обслуживает HTTP, `Ktm.HostedServices` выбирает фоновые обработчики.
`HostedServices__DataSaver__Enabled` по умолчанию `true`, `HostedServices__Binding__Enabled`
и `HostedServices__Interpretation__Enabled` — `false`. Binding обрабатывает события из журнала,
Interpretation пока зарегистрирован как каркас.

В корне репозитория создайте каталог `deploy/local/secrets` и файлы с паролями
`postgres_password`, `ktm_migrator_password`, `ktm_app_password`. Файлы предназначены для локальной
разработки и не входят в Git. Затем выполните:

```powershell
docker compose -f deploy/local/docker-compose.yml up -d
docker compose -f deploy/local/docker-compose.yml ps --all
```

Мигратор и `kafka-init` должны завершиться с кодом 0. PostgreSQL доступен на `localhost:15432`,
Kafka — на `localhost:19092`. Для запуска API с авторизацией настройте Identity по
[разделу 10](#10-аутентификация-и-управление-доступом-api), затем выполните
`dotnet run --project src/Ktm/Ktm.Api`.
Для Data Saver задайте настройки `DataSaver__Postgres__Host=localhost`,
`DataSaver__Postgres__Port=15432`, `DataSaver__Postgres__Database=ktm_revisor`,
`DataSaver__Postgres__Username=ktm_app`, путь к файлу в `DataSaver__Postgres__PasswordFile`,
`DataSaver__Postgres__SslMode=Disable`, `DataSaver__Kafka__BootstrapServers=localhost:19092`
и `DataSaver__Kafka__Topic=ktm.events.raw.skud`, затем запустите
`dotnet run --project src/Ktm/Ktm.HostedServices`.

Для каждого включённого обработчика ядра задайте отдельную секцию
`Ktm__Binding__Postgres__*` или `Ktm__Interpretation__Postgres__*` с полями `Host`, `Port`,
`Database` и `Password` либо `Password_FILE`. Для API секция
`Ktm__Api__Postgres__*` подключает контексты Directory и Identity. Значение пароля и файл
взаимоисключающие. API, Binding и Interpretation по умолчанию используют пользователя
`ktm_app` и общий файл `deploy/local/secrets/ktm_app_password`. Параметр `Username`
можно задать явно для каждого подключения. Валидация активных секций выполняется при старте.

EF Core используется для CRUD с отдельным scoped `DbContext` на модуль. Миграции схемы —
только SQL-файлы `db/migrations`, применяемые разовой задачей под `ktm_migrator`.

### 9.1. Привязка событий к сотрудникам

Нормализованное событие содержит внешний идентификатор человека, например PersonId из СКУД,
или сведения об устройстве, например номер камеры. PersonId имеет смысл в пределах источника,
а камера может обслуживать нескольких сотрудников. Для профиля нужен внутренний идентификатор
сотрудника КТМ, который определяет Binding.

Data Saver записывает событие в неизменяемый журнал `ktm.events`. Directory хранит соответствия
между внешними идентификаторами и сотрудниками. Binding читает журнал и ищет соответствие,
действовавшее в момент события. Если идентификатор не дал совпадений, Binding проверяет
активное правило для пары «источник и устройство» на тот же момент. Модули обмениваются
сохранёнными данными без прямых вызовов между обработчиками.

- `bound` — найден один сотрудник, его UUID записан в `employee_id`.
- `ambiguous` — есть несколько кандидатов, сотрудник ещё не определён.
- `unmatched` — подходящего соответствия нет.

Например, камера прислала событие без идентификатора человека, а её правило указывает на двух
сотрудников. Binding сохраняет версию 1 со статусом `ambiguous` и обоими кандидатами. Группа
появляется в очереди `GET /api/v1/bindings/unmatched`. После проверки администратор уточняет
правило для периода события. Если правило теперь однозначно указывает на одного сотрудника,
воркер добавляет версию 2 со статусом `bound`, сохраняя исходное событие и версию 1.

Связь с журналом задаёт ключ `(event_id, occurred_at)`. История хранится в
`ktm.event_bindings`, а `ktm.event_bindings_current` отдаёт последнюю версию по этому ключу.

- **События профиля (BE-04).** По `employee_id` выбирают текущие привязки `bound`, соединяют их
  с исходным журналом по ключу события и показывают события нужного сотрудника.
- **Интерпретация (BE-08).** Применяет бизнес-правила к исходному событию с установленным
  сотрудником и сохраняет результат интерпретации.
- **Расчёт (BE-09).** Использует привязку к сотруднику и результаты интерпретации для расчёта
  показателей и баллов за период.

Статусы `ambiguous` и `unmatched` дают нулевое влияние на нарушения и баллы по SYS-04.
В BE-05 работают воркер и API уточнений. Подключение трёх потребителей относится к задачам выше.

Миграция `V012__binding.sql` создаёт хранилище привязок и правил. Примените её вместе
с предыдущими миграциями до запуска Binding и API.

Для запуска отдельного обработчика из корня репозитория после подготовки локальной БД задайте
переменные в PowerShell и запустите хост:

```powershell
$env:HostedServices__DataSaver__Enabled = 'false'
$env:HostedServices__Binding__Enabled = 'true'
$env:Ktm__Binding__Postgres__Host = 'localhost'
$env:Ktm__Binding__Postgres__Port = '15432'
$env:Ktm__Binding__Postgres__Database = 'ktm_revisor'
$env:Ktm__Binding__Postgres__Username = 'ktm_app'
$env:Ktm__Binding__Postgres__Password_FILE = (Resolve-Path 'deploy/local/secrets/ktm_app_password').Path
dotnet run --project src/Ktm/Ktm.HostedServices
```

В этом режиме Kafka для Binding не требуется. Для совместного запуска задайте настройки
Data Saver из раздела выше и `HostedServices__DataSaver__Enabled=true`, сохранив параметры
Binding. В объединённом Compose-контуре настройка включения обработчика описана в
[инструкции развёртывания backend](../deploy/backend/README.md). В нём Binding включён по
умолчанию, `BINDING_ENABLED=false` отключает обработчик. Отдельный контур Data Saver описан
в [deploy/data-saver](../deploy/data-saver/).

При отдельном запуске хост регистрирует проверку `binding` через `HealthCheckService` и пишет
переходы `Binding ready` и `Binding not ready`. HTTP-маршрут health в этом режиме не
поднимается. При совместном запуске `/health/ready` дополнительно возвращает 503 с причиной
`binding_not_ready`, пока снимок не загружен или БД недоступна. Воркер удерживает PostgreSQL
advisory lock `7305`, поэтому активен один экземпляр обработчика.

Параметры `Binding__*` проверяются при старте включённого обработчика:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `Binding__PollInterval` | `00:00:01` | Период основного прохода |
| `Binding__SafetyLag` | `00:00:02` | Задержка перед обработкой полученных событий |
| `Binding__BatchSize` | `500` | Максимальное число событий на страницу |
| `Binding__GapWindow` | `00:10:00` | Окно поиска пропущенных событий |
| `Binding__GapScanInterval` | `00:01:00` | Интервал поиска пропусков |
| `Binding__CacheTtl` | `00:00:30` | Время жизни снимка справочников |
| `Binding__ErrorSummaryInterval` | `00:05:00` | Интервал агрегирования нерешённых событий в логе |

Все интервалы, кроме `SafetyLag`, должны быть положительными. `SafetyLag` может быть равен нулю,
`GapWindow` должен превышать его, а `BatchSize` должен быть больше нуля. Сводные логи содержат
источник, причину и количество событий без идентификаторов и payload.

Если событие становится видимым позади курсора после выхода из окна поиска пропусков, оно может
остаться в журнале без привязки и очереди уточнений. Такой результат возможен после позднего
коммита или длительного простоя воркера. Граница гарантии и целевая архитектура описаны в
[ADR-0014](../docs/adr/0014-be-05-binding-watermark.md).

Управление правилами доступно администратору, чтение правил и очереди уточнений — администратору
и кадровику. Контракт и примеры запросов находятся в [binding.openapi.json](../docs/api/binding.openapi.json)
и [binding.http](../docs/api/binding.http).

## 10. Аутентификация и управление доступом API

### 10.1. Настройка и первый администратор

Для BE01–BE03 примените SQL-миграции по `V011` включительно. `V009` добавляет основные
роли и режим временного пароля, `V010` расширяет справочники, `V011` добавляет данные профиля
и поддержку дублей. Задайте подключение `Ktm__Api__Postgres__*`, `Identity__Providers=local`
и параметры JWT. Провайдер `fake` доступен в `Development` и `Test`. При отключённом Identity
маршруты входа, администрирования и справочников недоступны.

В Compose задайте `ADMIN_LOGIN` и подключите секрет `bootstrap_password`. При прямом запуске
используйте `Identity__Local__AdminLogin` и `Identity__Local__AdminPassword`. При первом
успешном запуске bootstrap создаёт локальную запись при необходимости и назначает ей основную
роль `admin`. У существующей активной локальной записи сохраняется пароль. После успешной
инициализации перезапуск не восстанавливает отозванные назначения.
[Развёртывание backend](../deploy/backend/README.md) · [Настройка отдельного API](../deploy/auth-api/README.md)

Для JWT задайте `Identity__Tokens__Issuer`, `Identity__Tokens__Audience`,
`Identity__Tokens__SigningKeys__0__Kid` и один из параметров
`Identity__Tokens__SigningKeys__0__Key_FILE` или `Identity__Tokens__SigningKeys__0__Key`.
Ключ содержит не менее 32 случайных байтов после декодирования Base64. При ротации добавьте
новый `Kid` во все экземпляры, затем переставьте ключ на первое место для подписи новых JWT.
Старый ключ оставьте для проверки до истечения срока ранее выданных JWT с учётом допуска часов.
API читает настройки ключей при запуске.

### 10.2. Вход и сессия на фронтенде

| Запрос | Что передать | Успешный ответ |
|---|---|---|
| `POST /api/v1/auth/login` | `login` и `secret` в JSON | `200` с `accessToken`, `refreshToken`, `tokenType` и `expiresIn` |
| `GET /api/v1/auth/me` | `Authorization: Bearer <accessToken>` | `200` с профилем, включая `employeeId`, `role`, `scope` и `mustChangePassword` |
| `POST /api/v1/auth/change-password` | Bearer JWT, `currentPassword` и `newPassword` в JSON | `204`, затем выполните повторный вход |
| `POST /api/v1/auth/refresh` | `refreshToken` в JSON | `200` с новой парой токенов |
| `POST /api/v1/auth/logout` | `refreshToken` в JSON | `204` с отзывом семейства refresh-токенов |

После входа временным паролем `/auth/me` возвращает `mustChangePassword: true`. Покажите форму
смены пароля и используйте текущий access JWT для её отправки. Защищённые прикладные маршруты
и refresh в этом режиме возвращают `403` с типом проблемы `/problems/password-change-required`.
После смены пароля заново получите пару токенов через `/auth/login`.

Access JWT по умолчанию действует 15 минут, семейство refresh-токенов — 14 дней с момента входа.
Сроки задаются через `Identity__Tokens__AccessTokenLifetime` и `Identity__Tokens__RefreshTokenLifetime`.
Refresh выдаёт новую пару без продления срока семейства. Каждый refresh-токен одноразовый.
Повторное предъявление использованного refresh-токена отзывает семейство. Logout отзывает
refresh-токены, а access JWT действует до истечения срока. Сброс пароля или деактивация
пользователя прекращают действие обоих видов токенов.

Для `ktm_revisor` направляйте относительные URL `/api/v1/…` через прокси фронтенда с того же
HTTPS-origin. Для локальной разработки используйте прокси dev-сервера. В текущей
конфигурации API межсайтовые запросы CORS не настроены. Передавайте access JWT в `Authorization: Bearer <accessToken>`. Храните токены
в памяти приложения и исключите их из URL и логов. Если сессия должна переживать перезагрузку
страницы, BFF может хранить токены на своей стороне и выдавать браузеру сессионную cookie с
`HttpOnly`. Выполняйте одно обновление токенов одновременно для всей сессии, заменяйте оба
токена при успешном refresh и повторяйте исходный запрос один раз. При `401` от refresh очистите
сессию. При обычном `403` покажите отказ без попытки обновить токены.
[Контракт входа](../docs/api/auth.openapi.json) · [Примеры входа и смены пароля](../docs/api/auth.http)

### 10.3. Основные роли и локальные пользователи

Сервер использует актуальное основное назначение при проверке прикладных политик.
`groups` содержит данные провайдера. У учётной записи без основного назначения `/auth/me`
возвращает `role: null` и `scope: null`. Прикладные маршруты требуют подходящей основной роли.

| Основная роль | Область данных в `/auth/me` |
|---|---|
| `employee` | `self`, своя карточка по `employeeId` |
| `manager` | `departments`, доступ к управляемым подразделениям и их потомкам |
| `hr`, `executive`, `admin` | `all`, в пределах политики конкретного маршрута |

Для `employee` без привязки область остаётся пустой. Для `manager` сервер использует
`employeeId` пользователя и `manager_employee_id` в оргструктуре. Если управляемых
подразделений нет, область руководителя пуста. В `scope` для руководителя возвращаются
`departmentIds` и `includeDescendants: true`.
[Правила ролей и областей](../docs/adr/0011-local-auth-roles-and-data-scope.md)

Для работы с `/api/v1/users` нужны основная роль `admin` и соответствующее глобальное право
AUTH-05. Список поддерживает фильтры `q`, `role`, `active` и пагинацию `page`, `pageSize`.
Чтобы создать учётную запись и сразу привязать сотрудника, отправьте с токеном администратора
`POST /api/v1/users` с таким телом.

```json
{
  "login": "ivan.petrov",
  "name": "Иван Петров",
  "role": "employee",
  "employeeId": "11111111-1111-4111-8111-111111111111"
}
```

Подставьте UUID существующей карточки. Ответ `201` содержит `id` пользователя и
`temporaryPassword`, если поле `password` опущено. Выдайте пароль пользователю для первого
входа. `PATCH /api/v1/users/{id}` меняет имя, роль, активность и привязку. Явное
`employeeId: null` снимает привязку. `POST /api/v1/users/{id}/reset-password` отзывает
старые сессии и возвращает новый временный пароль.
[Контракт пользователей](../docs/api/users.openapi.json) · [Примеры управления пользователями](../docs/api/users.http)

### 10.4. Делегированные права AUTH-05 и аудит

`/api/v1/admin/*` поддерживает управление ролями с заданным набором прав и назначениями
в областях `global` или `department`. `GET /api/v1/admin/permissions` возвращает каталог
прав. `POST /api/v1/admin/roles` создаёт роль по `code`, `displayName` и `permissionCodes`,
а `PUT /api/v1/admin/roles/{roleId}/permissions` заменяет её набор прав. Администратор
может выдавать доступ только в пределах собственных прав и областей. Списки и карточки
ролей доступны через `GET /api/v1/admin/roles` и `GET /api/v1/admin/roles/{roleId}`.
`PUT /api/v1/admin/roles/{roleId}/status` с `{"active":false}` деактивирует роль.

Чтобы делегировать чтение совместимого справочника `GET /api/v1/directory/employees`,
создайте роль с `directory.employees.read` и назначьте её в нужном подразделении.
`PUT /api/v1/admin/users/{userId}/role-assignments` заменяет весь массив `assignments`.
Возьмите текущий список из `GET /api/v1/admin/users/{userId}` и добавьте назначение вида
`{"roleId":"<UUID роли>","scope":{"kind":"department","id":"<UUID подразделения>"}}`.
Сохраните существующую пару роли и области основного назначения, чтобы сохранить её признак
основной роли. Доступ к совместимому справочнику определяется правами AUTH-05, включая
область выбранного подразделения и его потомков. Прикладные маршруты BE01–BE03 используют
основную роль и её область.

Старые маршруты `GET /api/v1/admin/users` для списка и `POST /api/v1/admin/users` для создания,
`PUT /api/v1/admin/users/{userId}/employee`,
`PUT /api/v1/admin/users/{userId}/status` и `POST /api/v1/admin/users/{userId}/password-reset`
доступны для совместимых интеграций. Их тела запросов и правила выдачи делегированных прав
описаны в контракте AUTH-05. Для разбора отказов и проверки изменений используйте
`GET /api/v1/admin/audit?traceId=<traceId>` с соответствующим правом.
[Контракт AUTH-05](../docs/api/auth-admin.openapi.json) · [Примеры AUTH-05](../docs/api/auth-admin.http)

### 10.5. Оргструктура и справочники BE02

С токеном `hr`, `manager`, `executive` или `admin` доступны следующие запросы.

| Запрос | Назначение |
|---|---|
| `GET /api/v1/departments?format=tree` | Дерево видимых подразделений |
| `GET /api/v1/departments?format=flat&parentId=<UUID>` | Плоский список дочерних подразделений |
| `GET /api/v1/departments/{id}` | Карточка с дочерними узлами, навигационным путём и связями со СКУД |
| `GET /api/v1/job-roles` | Должности с фильтрами `category`, `q` и пагинацией |
| `GET /api/v1/work-schedules` | Графики работы |

Добавьте `includeInactive=true` к списку, чтобы включить неактивные подразделения.
Для заполнения оргструктуры используйте `dotnet Ktm.Api.dll import-directory`. Сначала
запустите импорт с `--dry-run` и проверьте отчёт. Разовую привязку персон СКУД запускает
`dotnet Ktm.Api.dll --link-skud`. Отдельный фоновый обработчик привязки включается через
`HostedServices__Directory__Enabled`. Для ручного ведения сотрудников используйте API BE03.
[Инструкция импорта и привязки](../db/seed/directory/README.md) ·
[Контракт справочников](../docs/api/directory.openapi.json) · [Примеры запросов](../docs/api/directory.http)

### 10.6. Поиск и карточки сотрудников BE03

`GET /api/v1/employees/search` доступен ролям `hr`, `manager`, `executive` и `admin`.
Запрос поддерживает поиск, фильтры подразделений, сортировку и пагинацию. Для выбора нескольких
подразделений повторите параметр `departmentIds`. `GET /api/v1/employees/{id}` возвращает
карточку в пределах области. Пользователь с ролью `employee` может открыть только свою карточку.

| Маршрут относительно `/api/v1/employees` | Доступ и действие |
|---|---|
| `POST /api/v1/employees`, `PATCH /{id}` | `hr` или `admin` создаёт либо редактирует карточку. Для частичного изменения используйте `application/merge-patch+json` |
| `POST /{id}/identifiers`, `DELETE /{id}/identifiers/{identifierId}` | `hr` или `admin` назначает либо закрывает внешний идентификатор с сохранением истории |
| `POST /{id}/archive`, `GET /duplicates` | `hr` или `admin` архивирует карточку либо получает список кандидатов в дубли |
| `POST /{id}/restore`, `POST /{id}/mark-duplicate` | `admin` восстанавливает карточку либо явно связывает дубль с основной карточкой |

Изменения карточек и идентификаторов записываются в аудит. `401` означает отсутствие действующей
сессии. `403` означает, что роль или состояние сессии запрещает операцию. Чтение отдельной
карточки сотрудника или подразделения возвращает `404` и для отсутствующей записи, и для
записи за пределами области доступа.
[Контракт сотрудников](../docs/api/employees.openapi.json) · [Примеры работы с карточками](../docs/api/employees.http)
