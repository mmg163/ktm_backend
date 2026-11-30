# Proposal

## Why

Каркас CORE-01 создал сборки `Ktm.Identity.Application/.Infrastructure` и зарегистрировал `IdentityDbContext`, но аутентификации нет: публичный REST API не защищён, учётные записи и сессии не существуют. AUTH-01 закрывает этот пробел по ADR-0009 и готовит точку расширения для реальных провайдеров (AUTH-02/03) и ролевой модели (AUTH-04), не блокируя параллельную работу над API.

## What Changes

- Ввести порт `IIdentityProvider` в `Ktm.Identity.Application` с `AuthenticateAsync(login, secret)`, `SupportsPasswordChange` и `Name`. Оркестратор опрашивает источники в порядке конфигурации и переходит к следующему только при отсутствии аккаунта. Новые провайдеры подключаются через одну точку расширения DI в Infrastructure.
- Создавать или связывать запись `ktm.users` при первом успешном входе по `(provider, external_id)`. Успешный вход обновляет `last_login_at` и профиль `display_name`/`groups` для дальнейшего refresh. `active=false` запрещает вход. `employee_id` хранится как UUID до появления FK Directory.
- Выпускать access JWT (HS256, `kid`, 15 минут по умолчанию) и непрозрачные refresh-токены (семейство на 14 дней по умолчанию). БД хранит SHA-256-хэши refresh. Ротация, отзыв всего семейства при повторе и идемпотентный logout сериализуются по семейству. Ротация ключа подписи по `kid` поддерживает перекрытие ключей.
- При явном задании провайдеров подключать в `Ktm.Api` JwtBearer и маршруты `POST /api/v1/auth/login`, `POST /api/v1/auth/refresh`, `POST /api/v1/auth/logout`, `GET /api/v1/auth/me` по `docs/api/auth.openapi.json`. Ошибка входа — единый 401 с идентификатором запроса, время ответа выровнено.
- Ввести порт `IAuditSink` (заглушка AUTH-01): структурированные события `login_success`, `login_failure`, `logout`, `lockout` без секретов, токенов и хэшей; пароли и токены не попадают также в логи и тела ошибок.
- Добавить идемпотентную SQL-миграцию `V006__identity.sql` (`ktm.users`, `ktm.refresh_tokens`, гранты `ktm_app`) и фейковый провайдер для `Development` и `Test`.
- Не входят (non-goals): реальные провайдеры `local` (Argon2id, AUTH-02) и LDAP (AUTH-03), RBAC/ABAC и области видимости (AUTH-04), MFA, смена пароля, полноценный аудит API-06.

## Capabilities

### New Capabilities

- `identity/authentication` — вход через сменных провайдеров, создание и связывание учётных записей, выпуск и валидация access JWT, ротация и отзыв refresh-токенов, эндпоинты `/api/v1/auth/*`, единый отказ входа и аудит событий аутентификации.

### Modified Capabilities

<!-- Нет: требования core/runtime-composition и data-saver не меняются; V006 продолжает процесс SQL-миграций, уже описанный в data-saver/schema-migration и core/runtime-composition. -->

## Impact

- Код: `Ktm.Identity.Application` (порт, оркестратор, модель, порты токенов/аудита), `Ktm.Identity.Infrastructure` (EF-модель, хранилища, выпуск JWT, фейковый провайдер, DI), `Ktm.Api` (эндпоинты, JwtBearer, конфигурация). Каркас `IdentityDbContext` наполняется моделью.
- БД: миграция `db/migrations/V006__identity.sql` — таблицы `ktm.users`, `ktm.refresh_tokens`, гранты `SELECT, INSERT, UPDATE` роли `ktm_app`; время UTC `timestamp without time zone` (ADR-0007).
- Пакеты: `Microsoft.AspNetCore.Authentication.JwtBearer` 10.0.15 (только `Ktm.Api`) и `Microsoft.IdentityModel.JsonWebTokens` 8.23.0 (`Ktm.Identity.Infrastructure`) через `Directory.Packages.props` (ADR-0001, ADR-0009). Application не получает ссылок на ASP.NET Core, EF Core, Npgsql, IdentityModel.
- API: новые публичные маршруты `/api/v1/auth/*` по зафиксированному контракту `docs/api/auth.openapi.json` и `docs/api/auth.http`; ломающих изменений действующих маршрутов нет.
- Конфигурация: `Identity__Providers` в CSV или индексированной форме включает модуль. При включении `ValidateOnStart` проверяет список и `Identity__Tokens__*` (сроки, Issuer/Audience, список ключей HS256 с `Kid`, секреты через `*_FILE`).
- Тесты: `Ktm.Identity.Tests` (оркестратор и ротация с фейковым провайдером и `FakeTimeProvider`), `Ktm.Api.IntegrationTests` (V006 и эндпоинты, Testcontainers PostgreSQL); регрессия Data Saver сохраняется.
