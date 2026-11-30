# Design

## Context

Мотивация — в [proposal.md](proposal.md). Дизайн целиком применяет [ADR-0009](../../../docs/adr/0009-identity-authentication.md) к модулю `Ktm.Identity`; контракт зафиксирован в `docs/api/auth.openapi.json` и `docs/api/auth.http`. Проверяемое поведение — в [identity/authentication](specs/identity/authentication/spec.md).

Текущее состояние: `Ktm.Identity.Application` пуст, `Ktm.Identity.Infrastructure` содержит только `IdentityDbContext` со схемой `ktm`; контекст уже регистрируется в `Ktm.Api` через `AddModuleDatabase<IdentityDbContext>` (секция `Ktm:Api:Postgres`, чтение `Password_FILE`, паттерн `Ktm.HostedServices/PostgresRegistration.cs`). `Ktm.Api` — minimal APIs, `AddProblemDetails`/`UseExceptionHandler` подключены. Миграции — идемпотентный SQL `db/migrations` (ADR-0004), последний номер `V005`. Ограничения: Application без ASP.NET Core/EF/Npgsql (ADR-0008), UTC `timestamp without time zone` (ADR-0007), `TreatWarningsAsErrors`, версии централизованно (ADR-0001).

## Goals / Non-Goals

**Goals:**

- Разложить решение ADR-0009 по слоям модуля и хосту так, чтобы оркестратор тестировался без ASP.NET и БД.
- Определить DDL-описание V006, DI/конфигурацию, механику reuse detection и конкурентной ротации, тестовую стратегию по практике репозитория.

**Non-Goals:**

- Реальные провайдеры `local`/LDAP, RBAC/ABAC, MFA, смена пароля, полноценный аудит API-06 (ADR-0009, раздел 4).
- Изменение действующих маршрутов, контрактов Data Saver и процесса миграций.

## Decisions

### 1. Размещение по слоям

`Ktm.Identity.Application` (без ссылок на ASP.NET Core, EF Core, Npgsql, IdentityModel):

- `IIdentityProvider` — `Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken ct)`, `bool SupportsPasswordChange`, `string Name`. `IdentityAuthResult` — успех (`ProviderName`, `ExternalId`, `DisplayName`, `Groups`) либо внутренний отказ (`account_not_found`, `invalid_credentials`, `locked`, `provider_unavailable`).
- Порты хранения и выпуска: `IUserStore` (upsert профиля и `last_login_at` активного пользователя по `(provider, external_id)`, чтение по id), `IRefreshTokenStore` (создание семейства, транзакционная ротация и отзыв семейства), `IAccessTokenIssuer` (выпуск JWT по данным пользователя и сроку), `IAuditSink` (структурированные события). Время берётся из `TimeProvider`, зарегистрированного в хосте.
- Оркестратор `AuthOrchestrator` — сценарии login/refresh/logout/me; принимает провайдеры как `IEnumerable<IIdentityProvider>` и упорядоченный список имён из опций, строит порядок опроса сам. Причина отказа наружу не передаётся: результат для HTTP — успех с данными либо типизированный отказ без кода.

`Ktm.Identity.Infrastructure`:

- EF-модель `User`/`RefreshToken` в существующем `IdentityDbContext` (явное сопоставление таблиц `ktm.users`, `ktm.refresh_tokens`, типов времени UTC); реализации `IUserStore`, `IRefreshTokenStore` на EF Core/Npgsql.
- `JwtAccessTokenIssuer` на `Microsoft.IdentityModel.JsonWebTokens` 8.23.0 (HS256, `kid`, claims по ADR-0009 п. 2.4).
- `LoggingAuditSink` — заглушка `IAuditSink` на `ILogger` со структурированными полями.
- `FakeIdentityProvider` с именем `fake` — фиксированный набор тестовых учёток (включая `ivanov`/`correct-secret` из `docs/api/auth.http`). Хост регистрирует его только в окружениях `Development` и `Test`. Это позволяет вручную запустить примеры с тем же хостом.
- DI extension-методы: `AddIdentityApplication(...)` (оркестратор, опции) и `AddIdentityInfrastructure(...)` (хранилища, issuer, аудит); точка расширения провайдера — `AddIdentityProvider<TProvider>()`, регистрирующая `IIdentityProvider` с уникальным `Name`. AUTH-02/03 добавляют свои провайдеры этим же методом.

`Ktm.Api`: пакет `Microsoft.AspNetCore.Authentication.JwtBearer` 10.0.15, настройка валидации bearer, minimal-API группа `/api/v1/auth` (login/refresh/logout/me), DTO и валидация запросов, преобразование отказов в единый 401 Problem Details. Опции Identity, JWT и auth-маршруты подключаются при явном задании `Identity:Providers`. Без этого параметра хост запускает существующие маршруты. Версии обоих пакетов задаёт `Directory.Packages.props`.

Альтернатива «логика входа в эндпоинтах» отклонена: нарушает тестируемость без ASP.NET и переносит правила ротации на границу HTTP.

### 2. Миграция V006 (DDL-описание; SQL пишет developer)

Идемпотентный `db/migrations/V006__identity.sql` под `ktm_migrator`, схема `ktm`, все временные поля `timestamp without time zone` в UTC:

- `CREATE TABLE IF NOT EXISTS ktm.users`: `id uuid PK`, `login text NOT NULL`, `provider text NOT NULL`, `external_id text NOT NULL`, `display_name text NOT NULL`, `groups text[] NOT NULL DEFAULT '{}'::text[]`, `employee_id uuid NULL` (без FK до реализации Directory), `active boolean NOT NULL DEFAULT true`, `last_login_at timestamp NULL`, `UNIQUE (provider, external_id)`, `UNIQUE (provider, login)`.
- `CREATE TABLE IF NOT EXISTS ktm.refresh_tokens`: `id uuid PK`, `user_id uuid NOT NULL REFERENCES ktm.users(id)`, `family_id uuid NOT NULL`, `token_hash bytea NOT NULL UNIQUE`, `created_at timestamp NOT NULL`, `expires_at timestamp NOT NULL`, `revoked_at timestamp NULL`, `replaced_by_id uuid NULL REFERENCES ktm.refresh_tokens(id)`; `CREATE INDEX IF NOT EXISTS` по `family_id`.
- `GRANT SELECT, INSERT, UPDATE ON ktm.users, ktm.refresh_tokens TO ktm_app` (UPDATE — для `last_login_at`, ротации и отзыва). DELETE не выдаётся: отзыв и ротация — только UPDATE, журнал сессий не удаляется приложением.

Повторный накат V006 не меняет схему и не падает; проверка — в интеграционных тестах по образцу `MigrateScriptTests`.

### 3. Конфигурация и DI

При явном задании `Identity:Providers` опции `IdentityOptions` привязываются к секции `Identity` (`Identity__*` в окружении) и проверяются через `ValidateOnStart`. Диагностика исключает значения секретов.

- `Providers` — непустой упорядоченный список имён. Допустимы CSV `Identity__Providers=ldap,local` и индексированная форма `Identity__Providers__0=ldap`, `Identity__Providers__1=local`. Пустое явное значение, смешение форм, пустые элементы, повторяющиеся и незарегистрированные имена отклоняются при старте.
- `Tokens:AccessTokenLifetime` (по умолчанию `00:15:00`), `Tokens:RefreshTokenLifetime` (`14.00:00:00`), `Tokens:Issuer`, `Tokens:Audience` — обязательны.
- `Tokens:SigningKeys` — список `{ Kid, Key, Key_FILE }`; ключ ≥32 байт после декодирования; ровно один источник значения (оба заданы — отказ старта, как в `PostgresRegistration`); первый ключ — текущий для подписи.
- `Login:MinDuration` — целевой минимум времени ответа входа для выравнивания (по умолчанию 250 мс; имя параметра — решение этого дизайна, ADR фиксирует только конфигурируемость).

JwtBearer в `Ktm.Api` настраивается тем же списком ключей (`IssuerSigningKeys` с `KeyId`, резолв по `kid`), `ClockSkew` ≤ 30 с, проверка issuer/audience/lifetime/signature. Пустой/недоступный `*_FILE` ключа валит старт обоих контуров одним валидатором опций. Ответ JwtBearer 401 приводится к Problem Details с trace id (событие `OnChallenge`), чтобы `/me` без токена не отдавал пустое тело.

### 4. Сценарии оркестратора и reuse detection

**Login.** Оркестратор переходит к следующему провайдеру только по `account_not_found`. Успех, неверный секрет, блокировка и недоступность провайдера завершают опрос. Активная запись создаётся либо связывается по `(provider, external_id)`. Успешный вход обновляет `login`, `display_name`, `groups` и `last_login_at`, сохраняя `active` и `employee_id`. Неактивная запись отклоняется без обновления. Успех выдаёт access JWT и refresh в новом семействе и пишет `login_success`. Отказ пишет `login_failure` с внутренней причиной, а `locked` также пишет `lockout`. Ответ 401 имеет одинаковые поля за исключением `traceId`. На ускоренных ветках выполняется фиктивная проверка и выдержка до `Login:MinDuration`.

**Refresh.** В одной транзакции `READ COMMITTED` найти `family_id` по SHA-256-хэшу предъявленного токена, захватить транзакционную advisory-блокировку PostgreSQL с детерминированным ключом семьи и перечитать запись после получения блокировки. Эту же блокировку используют ротация, обнаружение повтора и logout. Снимок состояния до блокировки не используется для решения.

- не найден → 401 (семейство неизвестно, отзывать нечего);
- найден и `replaced_by_id IS NOT NULL` или `revoked_at IS NOT NULL` → **reuse**: `UPDATE ... SET revoked_at = now WHERE family_id = @family AND revoked_at IS NULL`, аудит `lockout`, 401;
- `expires_at <= now` или пользователь неактивен → 401;
- иначе вставить новый токен того же семейства, затем выставить `replaced_by_id` на предъявленной строке. Немедленный FK требует такого порядка. Вставка и обновление фиксируются одним коммитом.

Срок жизни семейства абсолютный: `expires_at` всех токенов семейства равен моменту создания семейства + `RefreshTokenLifetime` (без продления при ротации) — «срок жизни семейства» по ADR-0009 п. 2.4.

Новый JWT получает `name` и `groups` из сохранённого профиля `ktm.users`, обновлённого последним успешным входом. Refresh не вызывает провайдера и не требует старый access JWT. Отзыв семьи вследствие повтора фиксируется до возврата 401.

**Logout.** Поиск семьи по хэшу, та же транзакционная блокировка и повторное чтение. Отзыв известного семейства фиксируется до 204. Неизвестный, истёкший или уже отозванный токен также даёт 204. Для успешного отзыва пишется `logout`. Access доживает свой срок.

**Me.** Валидация bearer на границе; `id`/`login`/`provider`/`employeeId`/`lastLoginAt` — из `ktm.users` по `sub`, `name`/`groups` — из claims токена. Пользователь удалён/неактивен после выдачи токена → 401.

### 5. Аудит и диагностика

`IAuditSink` принимает событие: тип (`login_success`, `login_failure`, `logout`, `lockout`), время UTC, `user_id`/`login` (если известен), провайдер, обезличенный код причины, trace id (передаётся с границы HTTP, `Activity.Current`). Заглушка пишет структурированный лог отдельной категорией. Секреты, токены и хэши не передаются в порт и не логируются; DTO запросов не попадают в логи middleware. Тест захватывает логи тестовым `ILoggerProvider` и проверяет отсутствие секретов.

### 6. Тестовая стратегия

- `Ktm.Identity.Tests` использует in-memory порты, фейковые провайдеры и `FakeTimeProvider`. Проверяет порядок и условия перехода между провайдерами, создание и связывание записи, профиль, неактивную учётку, единый отказ и выдержку времени, ротацию refresh и ключей, отзыв семейства, истечение сроков, идемпотентный logout и безопасные события аудита.
- `Ktm.Api.IntegrationTests` использует Testcontainers PostgreSQL, `WebApplicationFactory<Program>` и окружение `Test` с `Identity__Providers__0=fake`. Покрытие включает V006 и гранты, старт без Identity, login → me и refresh → me, конкурентный отзыв семьи, 204 logout, 401 с совпадающими полями кроме `traceId`, 400 валидации, 401 `/me` без токена и отсутствие секретов в захваченных логах.
- Регрессия: полный прогон `Ktm.DataSaver.Tests`, `Ktm.DataSaver.IntegrationTests`, `Ktm.Api.IntegrationTests`, `Ktm.Identity.Tests`; чистая сборка solution с `TreatWarningsAsErrors`; reviewer сверяет граф ссылок Application.

## Risks / Trade-offs

- [Timing-оракул LDAP-ветки] → выравнивание ограничено сетью; остаточный риск принят ADR-0009 и переносится в AUTH-03.
- [Гонки внутри семейства] → сериализация по `family_id`; PostgreSQL-тесты для двух refresh одним токеном и для refresh текущего токена одновременно с logout или повтором предка.
- [Забытый старый ключ подписи продлевает доверие] → операционная процедура «добавить → переключить → удалить после TTL access», контроль на ревью конфигурации (ADR-0009).
- [`employee_id` без FK] → целостность на прикладном уровне до реализации Directory; FK отдельной миграцией позже.
- [Изменения профиля у провайдера отражаются при следующем входе] → refresh берёт сохранённый профиль. Периодическое обновление атрибутов можно рассмотреть при AUTH-04.
- [Фейковый провайдер в сборке Infrastructure] → явное имя `fake` поддерживается только в `Development` и `Test`.

## Migration Plan

1. ADR-0009 утверждён лидом проекта. Профиль `display_name`/`groups` хранится в `ktm.users`.
2. Накат V006 разовой задачей под `ktm_migrator` (идемпотентен, обратимости данных нет — таблицы новые). Хосты стартуют после успешной миграции, как в CORE-01.
3. Откат: вернуть предыдущий образ API и конфигурацию без `Identity__*`; таблицы V006 остаются, действующие маршруты не затронуты.

## Open Questions

- Целевое значение `Login:MinDuration` по умолчанию (предложено 250 мс) — уточняется замерами при реализации AUTH-02, для фейкового провайдера некритично.
