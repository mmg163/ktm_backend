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

Фронтенд `ktm_revisor` находится в отдельном репозитории. Обработчики Binding и Interpretation
находятся на этапе каркаса (раздел 9). Правила контроля качества данных описаны в разделе 7.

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
и `HostedServices__Interpretation__Enabled` — `false`. У Binding и Interpretation пока
только каркасы, обработка событий появится в последующем изменении.

В корне репозитория создайте каталог `deploy/local/secrets` и файлы с паролями
`postgres_password`, `ktm_migrator_password`, `ktm_app_password`. Файлы предназначены для локальной
разработки и не входят в Git. Затем выполните:

```powershell
docker compose -f deploy/local/docker-compose.yml up -d
docker compose -f deploy/local/docker-compose.yml ps --all
```

Мигратор и `kafka-init` должны завершиться с кодом 0. PostgreSQL доступен на `localhost:15432`,
Kafka — на `localhost:19092`. Запустите API `dotnet run --project src/Ktm/Ktm.Api`.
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

## 10. Аутентификация и управление доступом API

### 10.1. Настройка и первый администратор

При `Identity__Providers=local` API работает с локальными учётными записями. Нужны PostgreSQL
в секции `Ktm__Api__Postgres__*`, миграции по `V008` включительно и настройки JWT.
Без `Identity__Providers` маршруты входа, администрирования и справочника недоступны.
В `Development` и `Test` отдельно доступен испытательный провайдер `fake`.

Для первого запуска задайте `Identity__Local__AdminLogin` (по умолчанию `admin`) и
`Identity__Local__AdminPassword`. При первом успешном запуске с этими параметрами API создаёт
локальную запись при необходимости и назначает глобальную роль `system-administrator`.
Привязка существующего активного аккаунта с локальными учётными данными сохраняет его пароль.
После успешной инициализации перезапуск не восстанавливает отозванные назначения.
Настройки PostgreSQL, файлы секретов и команды запуска описаны в [инструкции развёртывания](../deploy/auth-api/README.md).

JWT требует `Identity__Tokens__Issuer`, `Identity__Tokens__Audience` и
`Identity__Tokens__SigningKeys__0__Kid`. Ключ задаётся ровно одним из параметров
`Identity__Tokens__SigningKeys__0__Key_FILE` или `Identity__Tokens__SigningKeys__0__Key`.
Формат значения — Base64 от случайных байтов, не менее 32 после декодирования.
Сроки задаются через `Identity__Tokens__AccessTokenLifetime` и `Identity__Tokens__RefreshTokenLifetime`.
Для смены ключа добавьте новый `Kid` во все экземпляры, затем переставьте ключ на первое место
для подписи новых JWT. Старый ключ оставьте для проверки токенов до истечения их максимального срока и допуска часов.
API читает конфигурацию ключей при запуске.

### 10.2. Вход и сессия на фронтенде

| Запрос | Что передать | Успешный ответ |
|---|---|---|
| `POST /api/v1/auth/login` | JSON `{"login":"ivanov","secret":"<пароль>"}` | `200`, поля `accessToken`, `refreshToken`, `tokenType: "Bearer"`, `expiresIn` в секундах |
| `GET /api/v1/auth/me` | `Authorization: Bearer <accessToken>` | `200`, поля профиля `id`, `login`, `provider`, `name`, `groups`, `employeeId`, `lastLoginAt` |
| `POST /api/v1/auth/refresh` | JSON `{"refreshToken":"<текущий refreshToken>"}` | `200`, новая пара токенов |
| `POST /api/v1/auth/logout` | JSON `{"refreshToken":"<текущий refreshToken>"}` | `204`, отзыв семейства refresh-токенов |

Для запросов с JSON используйте `Content-Type: application/json`. Access JWT по умолчанию действует
15 минут, семейство refresh-токенов — 14 дней с момента входа. Обновление пары не продлевает срок семейства.
Каждый refresh-токен одноразовый. Повторное предъявление использованного refresh-токена отзывает семейство.
Logout отзывает refresh-токены, а выданный access JWT действует до истечения срока. Сброс пароля
или деактивация пользователя прекращают действие обоих видов токенов.

Для `ktm_revisor` передавайте `Authorization: Bearer <accessToken>` в защищённых запросах.
При прямой интеграции храните токены в памяти приложения и исключите их из URL и логов.
Если сессия должна переживать перезагрузку страницы, сервер фронтенда (BFF) может
хранить токены на своей стороне и выдавать браузеру сессионную cookie с `HttpOnly`.
Контракт `Ktm.Api` передаёт пару токенов в JSON.
Организуйте одно обновление токенов одновременно для всей сессии, в том числе между вкладками,
если они используют общий refresh-токен. Остальные запросы ждут обновления. При успешном refresh
замените оба токена и повторите исходный запрос один раз. При `401` от refresh очистите сессию
и покажите форму входа. При выходе очистите токены на клиенте независимо от ответа logout.
На `403` покажите отказ в доступе без попытки обновить токены.

Запросы из браузера направляйте на относительные URL `/api/v1/…` через прокси фронтенда.
В развёртывании отдавайте фронтенд и проксируйте API с одного HTTPS-origin, в разработке используйте
прокси dev-сервера. В текущей конфигурации `Ktm.Api` межсайтовые запросы CORS не настроены.
`/me` возвращает профиль, а `groups` содержит данные провайдера. Сервер проверяет действующие права
на каждом защищённом запросе. Обрабатывайте `403` даже если интерфейс уже показал действие пользователю.

### 10.3. Права, роли и области

Каталог `GET /api/v1/admin/permissions` содержит зарегистрированные в API права. Каталог доступен
для чтения. Администратор управляет составом ролей и назначениями, выбирая существующие коды.

| Код права | Действия | Область |
|---|---|---|
| `identity.admin.read` | Списки и карточки пользователей и ролей, каталог прав | `global` |
| `identity.admin.users.manage` | Создание и деактивация пользователей, назначение ролей, привязка сотрудника | `global` |
| `identity.admin.roles.manage` | Создание и деактивация ролей, изменение их прав | `global` |
| `identity.admin.password.reset` | Сброс пароля локальной записи | `global` |
| `identity.audit.read` | Просмотр журнала административных действий | `global` |
| `directory.employees.read` | Чтение справочника сотрудников | `global` или `department` |

Роль объединяет коды прав, а назначение конкретному пользователю связывает `roleId` и область.
На новой БД `system-administrator` включает все шесть прав. Роли `top-management`, `security`,
`department-manager`, `hr` и `analyst` заведены для политики конфликтов и изначально имеют пустой набор прав.
`{"kind":"global"}` означает область всей организации. `{"kind":"department","id":"<UUID подразделения>"}`
охватывает указанное подразделение и всех его потомков. При нескольких назначениях справочник
возвращает объединение доступных областей. Привязка `employeeId` связывает профиль с сотрудником.
Доступ к справочнику определяется назначениями ролей независимо от этой привязки.
Подразделения и сотрудники загружаются отдельно. Используйте UUID из справочника или из его загрузки.

При выдаче ролей API проверяет пары «право и область» у администратора. Глобальное право на управление
пользователями само по себе не даёт возможности раздать глобальное чтение справочника.
Изменения ролей и назначений учитываются в последующих запросах с уже выданным JWT.

| Маршрут относительно `/api/v1/admin` | Что делает |
|---|---|
| `GET /users`, `GET /users/{userId}` | Список и карточка пользователя, включая `assignments` |
| `POST /users` | Создаёт локальную запись по `login`, `displayName`, `password` и необязательному `provider: "local"` |
| `PUT /users/{userId}/role-assignments` | Целиком заменяет массив `assignments`. Пустой массив снимает все назначения |
| `PUT /users/{userId}/employee` | Устанавливает `employeeId`. `null` снимает привязку |
| `PUT /users/{userId}/status` | Деактивирует пользователя с телом `{"active":false}` |
| `POST /users/{userId}/password-reset` | Сбрасывает пароль по полю `newPassword` и возвращает `204` |
| `GET /roles`, `GET /roles/{roleId}` | Список и карточка роли, включая `permissionCodes` |
| `POST /roles` | Создаёт роль по `code`, `displayName` и `permissionCodes` |
| `PUT /roles/{roleId}/permissions` | Целиком заменяет массив `permissionCodes` |
| `PUT /roles/{roleId}/status` | Деактивирует роль с телом `{"active":false}` |
| `GET /permissions` | Возвращает каталог зарегистрированных прав |
| `GET /audit` | Возвращает журнал с фильтрами `traceId` и `eventId` |

Создание возвращает `201`, UUID в поле `id` и URI карточки в заголовке `Location`.
Пароль при создании и сбросе должен содержать от 8 до 1024 символов.
Для списков пользователей, ролей, аудита и сотрудников используйте `page` с единицы
и `pageSize` от 1 до 100 (по умолчанию 50). Страница содержит `items`, `page` и `pageSize`.

### 10.4. Практические сценарии

**Дать сотруднику доступ к своему подразделению.** Войдите под начальным администратором.
Передавайте его access JWT во всех следующих запросах администрирования.

1. Выполните `POST /api/v1/admin/users` с телом
   `{"login":"ivanov","displayName":"Иван Иванов","password":"<начальный пароль>"}`. Сохраните `id`.
2. Выполните `POST /api/v1/admin/roles` и сохраните `id` роли:

   ```json
   {
     "code": "department-directory-reader",
     "displayName": "Чтение справочника подразделения",
     "permissionCodes": ["directory.employees.read"]
   }
   ```

3. Выполните `PUT /api/v1/admin/users/{userId}/role-assignments`.
   Подставьте реальный UUID роли и UUID нужного подразделения:

   ```json
   {
     "assignments": [
       { "roleId": "<UUID роли>", "scope": { "kind": "department", "id": "<UUID подразделения>" } }
     ]
   }
   ```

4. При необходимости выполните `PUT /api/v1/admin/users/{userId}/employee` с
   `{"employeeId":"<UUID сотрудника>"}`. Войдите как `ivanov` и отправьте его JWT в
   `GET /api/v1/directory/employees?page=1&pageSize=50`. Ответ содержит только сотрудников
   выбранного подразделения и его поддерева. С тем же JWT запрос списка пользователей админки даст `403`.

**Изменить или снять доступ.** Откройте карточку пользователя или роли, отредактируйте массив
`assignments` или `permissionCodes` и отправьте его целиком соответствующим `PUT`.
Например, `{"assignments":[]}` снимает все назначения. Повторный запрос сотрудника к справочнику
со старым JWT вернёт `403`, если снято последнее право на чтение справочника.
Сброс пароля выполняется отдельным `POST /api/v1/admin/users/{userId}/password-reset`
с телом `{"newPassword":"<новый пароль>"}`. После `204` старые токены пользователя
перестают действовать, и пользователь входит заново с новым паролем.

**Разобрать отказ или проверить изменение.** На входе `401` означает отказ в аутентификации. UI показывает
общее сообщение без уточнения, существует ли пользователь. На защищённом маршруте `401` требует действующей сессии.
`403` означает недостающие права. Код `access_grant_exceeds_authority` указывает, что запрошенный
доступ выходит за полномочия администратора. `409 role_combination_forbidden` возвращает
конфликтующие коды ролей в `conflictingRoles`, например для `system-administrator` и
`top-management`. `409 last_administrator` защищает последнюю действующую запись
с полномочиями системного администратора. При конфликте отобразите причину и предложите изменить набор ролей.
Сохраните `traceId` из ответа ошибки для поиска отказа через `GET /api/v1/admin/audit?traceId=<traceId>`.
Успешные изменения и их снимки `before` / `after` доступны в журнале. Пароли и токены в журнал не записываются.

[Контракт входа](../docs/api/auth.openapi.json) · [Контракт администрирования](../docs/api/auth-admin.openapi.json) ·
[Примеры запросов входа](../docs/api/auth.http) · [Примеры запросов администрирования](../docs/api/auth-admin.http) ·
[Политика конфликтующих ролей](../docs/adr/0010-identity-access-administration.md#эксплуатация)
