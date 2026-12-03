# ADR-0009. Identity: аутентификация, провайдеры, JWT и refresh-токены (AUTH-01)

- Статус: утверждён лидом проекта 2026-11-30 для реализации AUTH-01.
- Дата: 2026-11-29
- Область: AUTH-01, модуль `Ktm.Identity` (`Ktm.Identity.Application`, `Ktm.Identity.Infrastructure`), `Ktm.Api`, миграция `V006`.
- Связанные документы: [ADR-0001](0001-backend-stack.md) (стек, правила пакетов), [ADR-0004](0004-db-migrations.md) (SQL-миграции), [ADR-0007](0007-utc-timestamp-storage.md) (UTC `timestamp without time zone`), [ADR-0008](0008-core-architecture.md) (границы модулей, конфигурация, роль `ktm_app`), `docs/api/auth.openapi.json`, `docs/api/auth.http`, `docs/04-ролевая-модель.md`, `docs/07-нефункциональные-требования.md` п. 7.7.

## 1. Контекст

Каркас CORE-01 поставил сборки `Ktm.Identity.Application/.Infrastructure` и зарегистрировал `IdentityDbContext` в `Ktm.Api`, но аутентификации нет: публичный REST API не защищён. AUTH-01 должен дать: вход через сменных провайдеров (local с Argon2id — AUTH-02, LDAP — AUTH-03, позже), access JWT и ротируемые refresh-токены, endpoints `/api/v1/auth/*`, аудит событий входа.

Ограничения действующих ADR: Application без ссылок на ASP.NET Core, EF Core, Npgsql (ADR-0008); секреты только из окружения или `*_FILE`, опции `ValidateOnStart` (ADR-0001, ADR-0008); DDL — идемпотентный SQL `V006` под `ktm_migrator`, хосты под общей ролью `ktm_app` (ADR-0004, ADR-0008); время — UTC, хранение `timestamp without time zone` (ADR-0007); только бесплатные библиотеки, версии централизованно (ADR-0001).

Рассмотренный «дефолтный» вариант — ASP.NET Core Identity — отклонён (раздел 2.1). Реальные провайдеры, RBAC/ABAC и MFA в AUTH-01 не входят (раздел 4).

## 2. Решение

### 2.1. Отказ от пакетов ASP.NET Core Identity

`Microsoft.AspNetCore.Identity.*` и `Microsoft.Extensions.Identity.*` не используются:

1. `PasswordHasher<T>` — PBKDF2; требование AUTH-02 — Argon2id. Форматы несовместимы, кастомный `IPasswordHasher` всё равно вытесняет единственную полезную часть пакета.
2. Схема `AspNetUsers`/`AspNetRoles`/... конфликтует с собственной таблицей `users` (раздел 2.5) и тянет EF-модель Identity в наш `IdentityDbContext`, размывая границы модуля.
3. LDAP — провайдер аутентификации, а не хранилище пользователей; готового LDAP user store в Identity нет, `UserManager` поверх LDAP не работает без дублирования учёток.
4. `SignInManager`, cookie-схема и `IUserStore` — инфраструктура HTTP/хранения внутри прикладного слоя; это нарушает запрет ADR-0008 на ASP.NET Core в Application.

Вместо этого — платформенные примитивы: `Microsoft.AspNetCore.Authentication.JwtBearer` (валидация bearer в `Ktm.Api`) и `Microsoft.IdentityModel.JsonWebTokens` (выпуск JWT в `Ktm.Identity.Infrastructure`). Прикладная логика (оркестрация провайдеров, ротация, reuse detection) — в Application на собственных портах, тестируется с фейковым провайдером без ASP.NET и БД.

### 2.2. Пакеты и версии

Проверены по nuget.org 2026-11-29 (nuspec: лицензия MIT у обоих, без платных условий):

| Пакет | Версия | Где используется | Примечание |
|---|---|---|---|
| `Microsoft.AspNetCore.Authentication.JwtBearer` | 10.0.15 | только `Ktm.Api` | ветка 10.0.x по платформе net10.0, выровнена с `Microsoft.AspNetCore.OpenApi` 10.0.15; зависимость `Microsoft.IdentityModel.Protocols.OpenIdConnect` 8.19.2 |
| `Konscious.Security.Cryptography.Argon2` | 1.3.1 | `Ktm.Identity.Infrastructure` | Хэширование паролей Argon2id (AUTH-02, MIT) |

Прямая фиксация `JsonWebTokens` 8.23.0 поднимает транзитивные IdentityModel-пакеты с 8.19.2 (их тянет JwtBearer) до 8.23.0 — одна ветка 8.x, breaking-изменений в пределах ветки нет. Совместимость подтверждается прогоном `dotnet restore` без NU1xxx и `dotnet test` (ADR-0001). Версии добавляются в `src/Ktm/Directory.Packages.props` задачей developer; Application ссылок на эти пакеты не получает. Таблица пакетов ADR-0001 дополнена строками со ссылкой на этот ADR.

### 2.3. Порт `IIdentityProvider` и выбор провайдеров

Порт живёт в `Ktm.Identity.Application`:

- `Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken ct)` — результат: успех либо отказ. Успех несёт имя провайдера, внешний идентификатор (`external_id`), отображаемое имя и группы. Внутренние причины отказа: `account_not_found`, `invalid_credentials`, `locked`, `provider_unavailable`. Причина служит для маршрутизации и аудита. Клиент получает единый 401 (раздел 2.7).
- `bool SupportsPasswordChange` — признак для будущей смены пароля (вне AUTH-01).
- `string Name` — уникальное имя провайдера, совпадает со значением в конфигурации.

Источник выбирается упорядоченным списком. Допустимы `Identity__Providers=ldap,local` и индексированная форма `Identity__Providers__0=ldap`, `Identity__Providers__1=local`. Смешение форм, пустые элементы и список, дубликаты и неизвестные имена отклоняются при старте без вывода секретов. Оркестратор переходит к следующему провайдеру только по `account_not_found`. Успех, неверный секрет, блокировка и недоступность источника завершают опрос. Неактивная учётная запись КТМ после успеха провайдера также завершает вход отказом.

Если `Identity:Providers` не задан, хост запускает существующие маршруты без аутентификации КТМ и без карты `/api/v1/auth`. Явно заданный список включает модуль и обязательную проверку его опций при старте. DI-точка расширения — `AddIdentityProvider<TProvider>()` в Infrastructure (ADR-0008). AUTH-01 поставляет `fake` для сред `Development` и `Test`. `local` и `ldap` регистрируют AUTH-02 и AUTH-03.

### 2.4. Токены

**Access JWT.** Подпись HMAC-SHA256 (HS256). Валидатор один — монолит `Ktm.Api` (ADR-0008), внешних валидаторов нет, поэтому симметричный ключ достаточен. Claims: `sub` (UUID `users.id`), `name`, `provider`, `groups`, стандартные `iss`, `aud`, `exp`, `iat`, `jti`; заголовок `kid`. Срок по умолчанию 15 минут (`Identity__Tokens__AccessTokenLifetime`), конфигурируемо. `ClockSkew` валидатора — минимальный (не более 30 с).

**Ключ подписи и ротация.** Ключ — секрет не короче 32 байт, только из `Identity__Tokens__SigningKeys__<n>__Key` / `...__Key_FILE` (ADR-0008). Конфигурация несёт список ключей с `Kid`; подписывается текущим (первым активным), валидатор принимает любой ключ из списка по `kid`. Смена без простоя: добавить новый ключ → сделать его текущим → удалить старый после истечения максимального срока access (15 мин по умолчанию). Пустой список, короткий ключ или недоступный `*_FILE` — отказ старта.

**Refresh.** Непрозрачный случайный токен (криптографический RNG, не менее 256 бит энтропии), клиенту выдаётся один раз; в БД хранится только SHA-256-хэш (SHA-256 достаточен: токен — высокоэнтропийная случайная величина, перебор невозможен; медленный KDF не нужен). Каждый токен принадлежит семейству (`family_id`), создаётся при входе. При каждом использовании токен ротируется: старый помечается использованным (`replaced_by_id`), выдаётся новый в том же семействе. **Reuse detection**: предъявление уже использованного или отозванного токена отзывает всё семейство и пишет событие `lockout` в аудит. Срок жизни семейства по умолчанию 14 дней (`Identity__Tokens__RefreshTokenLifetime`), конфигурируемо; истёкший или отозванный токен — 401. Logout отзывает семейство предъявленного токена.

Ротация, обнаружение повторного использования и logout сериализуются транзакционной advisory-блокировкой PostgreSQL по `family_id`. После её получения состояние токена читается заново в транзакции `READ COMMITTED`. При ротации новая строка вставляется перед обновлением `replaced_by_id` из-за внешнего ключа. Вставка и отметка использования фиксируются одним коммитом. Отзыв семьи фиксируется до возврата 401 или 204.

### 2.5. Схема БД, миграция V006

Идемпотентный SQL `db/migrations/V006__identity.sql` под `ktm_migrator` (ADR-0004), схема `ktm`, время — `timestamp without time zone` в UTC (ADR-0007), идентификаторы — UUID:

- `ktm.users`: `id uuid PK`, `login text NOT NULL`, `provider text NOT NULL`, `external_id text NOT NULL`, `display_name text NOT NULL`, `groups text[] NOT NULL DEFAULT '{}'::text[]`, `employee_id uuid NULL`, `active boolean NOT NULL DEFAULT true`, `last_login_at timestamp without time zone NULL`. Уникальность: `UNIQUE (provider, external_id)` и `UNIQUE (provider, login)`. `employee_id` — **без FK**: модуль Directory не реализован (ADR-0008), ссылка станет FK отдельной миграцией после появления таблицы сотрудников.
- `ktm.refresh_tokens`: `id uuid PK`, `user_id uuid NOT NULL REFERENCES ktm.users(id)`, `family_id uuid NOT NULL`, `token_hash bytea NOT NULL UNIQUE`, `created_at`, `expires_at`, `revoked_at NULL`, `replaced_by_id uuid NULL REFERENCES ktm.refresh_tokens(id)`; индекс по `family_id`. Все временные поля — UTC `timestamp without time zone`.

Права: V006 выдаёт `ktm_app` `SELECT, INSERT, UPDATE` на обе таблицы. Граница доступа задаётся портами и `IdentityDbContext` (ADR-0008). Первый успешный вход создаёт учётную запись или связывает её с заранее созданной по `(provider, external_id)`. Каждый успешный вход обновляет логин, `display_name`, `groups` и `last_login_at`. `active` и `employee_id` существующей записи сохраняются. При `active=false` вход отклоняется без обновления профиля или времени последнего входа.

### 2.6. Контракт API

Зафиксирован в `docs/api/auth.openapi.json` (OpenAPI 3.0) и `docs/api/auth.http`, семантика по скиллу `$dotnet-webapi`:

| Endpoint | Успех | Ошибки |
|---|---|---|
| `POST /api/v1/auth/login` (`login`, `secret`) | 200: `accessToken`, `tokenType=Bearer`, `expiresIn` (сек), `refreshToken` | 400 валидация; 401 единый без причины; 500 |
| `POST /api/v1/auth/refresh` (`refreshToken`) | 200: новая пара (refresh ротирован) | 400; 401 невалидный/истёкший/отозванный/reuse; 413; 500 |
| `POST /api/v1/auth/logout` (`refreshToken`) | 204, идемпотентно (семейство отозвано; неизвестный токен тоже 204, без оракула) | 400; 413; 500 |
| `GET /api/v1/auth/me` (Bearer) | 200: `id`, `login`, `provider`, `name`, `groups`, `employeeId`, `lastLoginAt` | 401 без/с невалидным access; 500 |

Ошибки аутентификации — Problem Details (`application/problem+json`) с `traceId` запроса (ADR-0008). Для 401 на `/me` сервер выставляет `WWW-Authenticate: Bearer`. Для refresh и logout превышение лимита тела запроса 16 КиБ даёт 413 без тела. Время в ответах — UTC ISO 8601 с `Z`, DTO — `DateTimeOffset`. При refresh новый JWT получает `name` и `groups` из последнего сохранённого профиля `ktm.users`. `/me` читает эти два поля из предъявленного access JWT, остальные поля — из записи пользователя. Токены и секреты не попадают в логи, аудит и тела ошибок.

### 2.7. Единый 401 и выравнивание времени

Неизвестный логин, неверный секрет, блокировка, недоступность провайдера и неактивная учётка дают один 401. Тела Problem Details различаются только `traceId` запроса. На ускоренной ветке выполняется фиктивная проверка, затем выдерживается конфигурируемый минимум длительности входа. Измерение влияния сетевых задержек LDAP относится к AUTH-03. Внутренняя причина отказа сохраняется в аудите.

### 2.8. Аудит

Порт `IAuditSink` в Application — заглушка AUTH-01 со структурированным логом событий `login_success`, `login_failure`, `logout`, `lockout`. `lockout` пишется при отказе провайдера `locked` вместе с `login_failure`, а также при повторном предъявлении использованного или отозванного refresh. Поля: тип события, время UTC, `user_id`/`login` (если известен), провайдер, обезличенная причина, trace ID. Секреты, токены и хэши исключены. Полный контракт аудита определяет API-06, политика блокировки относится к AUTH-02/03.

### 2.9. Конфигурация (сводка)

| Параметр | По умолчанию | Примечание |
|---|---|---|
| `Identity__Providers` или `Identity__Providers__<n>` | отключено | CSV или индексированный список, явное значение включает модуль |
| `Identity__Tokens__AccessTokenLifetime` | `00:15:00` | срок access JWT |
| `Identity__Tokens__RefreshTokenLifetime` | `14.00:00:00` | срок жизни семейства refresh |
| `Identity__Tokens__Issuer` / `__Audience` | — | обязательны, проверяются валидатором |
| `Identity__Tokens__SigningKeys__<n>__Kid` / `__Key` / `__Key_FILE` | — | список действующих ключей HS256, ≥32 байт; первый — текущий |

Для включённого модуля все опции проверяются через `ValidateOnStart`. Сообщения об ошибках не содержат значений секретов (ADR-0001, ADR-0008).

### 2.10. Тесты

xUnit v2 (ADR-0001): оркестратор и ротация тестируются с фейковым `IIdentityProvider` и `FakeTimeProvider` без ASP.NET и БД — порядок опроса, единый 401, ротация, reuse → отзыв семейства, истечение сроков, ротация ключей по `kid`. Поведение SQL V006 и endpoints — интеграционные тесты (Testcontainers PostgreSQL, `Ktm.Api.IntegrationTests`). Тесты на метафайлы не пишутся (ADR-0001).

## 3. Альтернативы

- **ASP.NET Core Identity.** Отклонена: несовместимость PBKDF2 с Argon2id, конфликт схемы `AspNetUsers` с `users`, отсутствие LDAP-store, нарушение границ Application (раздел 2.1).
- **RSA/ECDSA вместо HS256.** Нужна, когда подпись проверяют внешние сервисы (публичный ключ). Валидатор один — монолит; асимметрия добавляет управление ключами без выигрыша. Отклонена до появления внешних валидаторов.
- **JWT в качестве refresh.** Stateless-refresh нельзя отозвать до истечения; reuse detection и logout требуют состояния. Отклонена.
- **Хранение refresh в открытом виде или обратимо.** Компрометация БД давала бы действующие сессии. Отклонена: только SHA-256-хэш.
- **Cookie-сессии.** Фронтенд — отдельный SPA-репозиторий, потребляет REST с bearer; cookie добавила бы CSRF-защиту и связала бы хосты. Отклонена.
- **Отдельный сервис аутентификации.** Противоречит модульному монолиту ADR-0008; отдельный процесс не нужен при одном валидаторе.

## 4. Последствия

- Новые пакеты — только через `Directory.Packages.props` (задача developer); таблица ADR-0001 дополнена. Application не получает ссылок на JwtBearer/IdentityModel/EF — reviewer сверяет граф ссылок.
- V006 добавляет гранты `ktm_app` на `users`/`refresh_tokens`; общая роль по-прежнему не изолирует модули в БД (ADR-0008).
- Ротация ключа — операционная процедура (добавить → переключить → удалить после TTL access); простоя нет, но забытый старый ключ продлевает доверие к старым токенам — контроль на ревью конфигурации.
- Non-goals AUTH-01: реальные провайдеры `local` (Argon2id — AUTH-02) и LDAP (AUTH-03), RBAC/ABAC и области видимости (AUTH-04), MFA, смена пароля, полноценный аудит API-06. Порт `SupportsPasswordChange` и `groups` в claims — заделы под них.
- AUTH-02 реализовал `local` с Argon2id. BE-01 развивает локальный парольный цикл, добавляет прикладные роли и область данных. [ADR-0011](0011-local-auth-roles-and-data-scope.md)
- Риски и открытые вопросы: (1) timing-оракул LDAP-ветки — выравнивание ограничено сетью, решение за AUTH-03; (2) политика lockout (пороги/окна) не определена — фиксируется в AUTH-02/03; (3) выбор корпоративного поставщика остаётся открытым (ADR-0008); (4) `employee_id` без FK до реализации Directory — целостность ссылки на прикладном уровне; (5) `name`/`groups` в access-токене живут до 15 мин и не обновляются при изменении данных у провайдера — приемлемо для AUTH-01, пересмотр при AUTH-04.
