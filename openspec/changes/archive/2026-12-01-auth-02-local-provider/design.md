# Design: AUTH-02. Провайдер «локальная БД»

## Архитектурные решения
1. **Библиотека хэширования**: Добавить `Konscious.Security.Cryptography.Argon2` (версия 1.3.1, MIT) в `Directory.Packages.props`. Зафиксировать в ADR-0001.
2. **Миграция БД**: Новая миграция `V007__local_credentials.sql` в `db/migrations/` (или добавление в существующую структуру миграций под `ktm_migrator`). Создает таблицу `ktm.local_credentials` и выдает гранты на `ktm_app`.
3. **Модуль `Ktm.Identity.Infrastructure`**: Реализация интерфейса `IIdentityProvider` для провайдера `"local"`. Инкапсуляция генерации соли, хэширования Argon2id, проверки пароля, подсчета неудачных попыток и установки `locked_until`.
4. **Конфигурация**: Секция `Identity:Local` в `IdentityOptions` (валидация через `ValidateOnStart`):
   - `MinPasswordLength` (по умолчанию 8)
   - `MaxFailedAttempts` (по умолчанию 5)
   - `LockoutDuration` (по умолчанию 15 минут)
   - Параметры Argon2id (`Iterations`, `MemorySize`, `DegreeOfParallelism`)
5. **Seed администратора**: Hosted service или инициализатор при старте хоста, проверяющий наличие локального админа и создающий его при старте, если задан секрет.
