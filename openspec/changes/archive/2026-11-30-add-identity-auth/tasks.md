# Tasks

[ADR-0009](../../../docs/adr/0009-identity-authentication.md) утверждён лидом проекта. Код реализует developer, каждую группу проверяет reviewer. Замечания блокируют отметку задачи и коммит.

Объём работ — в [design.md](design.md), проверяемое поведение — в [identity/authentication](specs/identity/authentication/spec.md), контракт — `docs/api/auth.openapi.json`.

## 1. Миграция V006

- [x] 1.1 Написать идемпотентный `db/migrations/V006__identity.sql` по DDL дизайна (раздел 2). Включить `ktm.users` с `display_name` и `groups`, `ktm.refresh_tokens`, уникальности, индекс `family_id`, гранты `SELECT, INSERT, UPDATE` для `ktm_app`, временные поля `timestamp without time zone` UTC. Интеграционные тесты Testcontainers подтверждают повторный накат, типы колонок и отсутствие права DELETE.

## 2. Порты и оркестратор Application

- [x] 2.1 Добавить в `Ktm.Identity.Application` порт `IIdentityProvider` (`AuthenticateAsync`, `SupportsPasswordChange`, `Name`), `IdentityAuthResult` с обезличенными кодами отказа, порты `IUserStore`, `IRefreshTokenStore`, `IAccessTokenIssuer`, `IAuditSink` и прикладные модели. Проверка: проект собирается с `TreatWarningsAsErrors`; в графе ссылок нет ASP.NET Core, EF Core, Npgsql, IdentityModel (сверяет reviewer).
- [x] 2.2 Реализовать login. Следующий провайдер вызывается только по `account_not_found`. Активная запись создаётся или связывается по `(provider, external_id)`, с обновлением профиля и `last_login_at`. Для отказа применяются единый результат, фиктивная проверка ускоренной ветки, выдержка до `Login:MinDuration` и аудит, с дополнительным `lockout` по `locked`. Unit-тесты с фейковыми провайдерами, in-memory портами и `FakeTimeProvider` проверяют порядок, переход, терминальные отказы, связывание, обновление профиля, отказ неактивной записи и выдержку.
- [x] 2.3 Реализовать refresh, logout и me. Unit-тесты проверяют новую пару и профиль из сохранённой записи, повторное предъявление с отзывом семейства и `lockout`, абсолютный срок семейства без продления, истечение и отзыв, идемпотентный logout и поля `/me` из записи и claims.

## 3. Инфраструктура

- [x] 3.1 Зафиксировать версии `Microsoft.AspNetCore.Authentication.JwtBearer` 10.0.15 и `Microsoft.IdentityModel.JsonWebTokens` 8.23.0 в `src/Ktm/Directory.Packages.props`. Наполнить `IdentityDbContext` EF-моделью с профилем пользователя и реализовать хранилища. Операции refresh/reuse/logout используют транзакционную блокировку по семье и перечитывают состояние после её получения. Ротация вставляет преемника до обновления FK. Интеграционные тесты PostgreSQL под `ktm_app` проверяют upsert, хранение только хэша, ротацию, два параллельных refresh одним токеном и гонку refresh текущего токена с logout или повторным предъявлением предка. После отзыва новый refresh семьи должен отклоняться. `dotnet restore` проходит без NU1xxx.
- [x] 3.2 Реализовать `JwtAccessTokenIssuer` (HS256, `kid`, claims по ADR-0009 п. 2.4) и `IdentityOptions` с `ValidateOnStart`. Тесты проверяют JWT и список ключей, порядок в CSV и индексированной форме, отказ для смешанных, пустых, дублирующихся или неизвестных провайдеров, короткого ключа, одновременного задания двух источников ключа и недоступного `*_FILE`. Сообщения об ошибках исключают секреты.
- [x] 3.3 Реализовать `FakeIdentityProvider` с именем `fake` и фиксированными тестовыми учётками, extension-методы `AddIdentityApplication`, `AddIdentityInfrastructure` и точку расширения `AddIdentityProvider<T>()`. Тесты DI проверяют порядок, добавление второго провайдера без изменения оркестратора и запрет `fake` за пределами `Development` и `Test`.

## 4. Эндпоинты Ktm.Api

- [x] 4.1 Подключить JwtBearer-валидацию в `Ktm.Api` (ключи по `kid` из того же списка, `ClockSkew` ≤ 30 с, проверка issuer/audience/lifetime) и привести 401 валидатора к Problem Details с trace id. Проверка: интеграционные тесты — `/me` без токена, с невалидным и с истёкшим токеном → 401 `application/problem+json`; токен со старым `kid` принимается до удаления ключа.
- [x] 4.2 Реализовать группу `/api/v1/auth` по `docs/api/auth.openapi.json` и подключать её с JwtBearer только при явной конфигурации провайдеров. Интеграционные тесты проверяют старт существующего API без Identity, а в окружении `Test` с `Identity__Providers__0=fake` проверяют login → me, refresh → me с сохранённым профилем, отзыв семьи, идемпотентный 204 logout, одинаковые поля двух 401 за исключением `traceId`, 400 с ошибками по полям и UTC с `Z`.
- [x] 4.3 Задокументировать в `src/README.md` настройки `Identity__*`, процедуру ротации ключа (добавить → переключить → удалить после TTL access) и ручной прогон `docs/api/auth.http` с провайдером `fake`. Проверка: ручной прогон примеров `auth.http` по инструкции даёт ответы, совпадающие с контрактом.

## 5. Аудит и защита диагностики

- [x] 5.1 Реализовать `LoggingAuditSink` как заменяемую реализацию `IAuditSink`. Unit-тесты проверяют структурированные поля `login_success`, `login_failure`, `logout`, `lockout`, в том числе `lockout` при отказе провайдера `locked` и повторном refresh.
- [x] 5.2 Проверить отсутствие секрета входа, ключей подписи, refresh-токенов, их хэшей и access JWT в логах, аудите и телах ошибок. Захватывать логи для успешных и неуспешных login, refresh и logout. Успешные ответы login и refresh содержат новую пару токенов.

## 6. Приёмка и регрессия

- [x] 6.1 Выполнить чистую сборку solution с `TreatWarningsAsErrors` и полный прогон `Ktm.Identity.Tests`, `Ktm.Api.IntegrationTests`, `Ktm.DataSaver.Tests`, `Ktm.DataSaver.IntegrationTests`. Reviewer сверяет граф ссылок Application с ADR-0008/0009, наличие утверждения ADR лидом, состав грантов V006 и конфигурацию ключей; критерии AUTH-01 закрыты: вход через фейковый провайдер выдаёт токены, `/me` возвращает пользователя, reuse отзывает цепочку, смена провайдера — только конфигурация. Проверка: все наборы тестов зелёные, замечаний reviewer нет.

## Workflow follow-up

- Коммит и пуш только в ветку `feature/add-identity-auth` после положительного ревью; в `main` не пушить.
- После приёмки архивировать изменение (`openspec archive`) и синхронизировать спеку `identity/authentication` в `openspec/specs/`.
