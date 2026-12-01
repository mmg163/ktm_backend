# Spec: AUTH-02. Провайдер «локальная БД»

## Требования

### 1. Хранение учетных данных
- Таблица `ktm.local_credentials`:
  - `user_id` uuid PK REFERENCES ktm.users(id) ON DELETE CASCADE
  - `password_hash` bytea NOT NULL
  - `salt` bytea NOT NULL
  - `iterations` integer NOT NULL
  - `memory_size` integer NOT NULL
  - `parallelism` integer NOT NULL
  - `must_change` boolean NOT NULL DEFAULT false
  - `failed_attempts` integer NOT NULL DEFAULT 0
  - `locked_until` timestamp without time zone NULL
  - `password_changed_at` timestamp without time zone NOT NULL
- Пароли хэшируются с помощью алгоритма Argon2id.
- Сырые пароли и хэши никогда не логируются и не передаются в ответе API.

### 2. Политика паролей и блокировка
- Конфигурируемые параметры политики паролей (`Identity__Local__MinPasswordLength`, запрет совпадения с логином).
- При превышении `Identity__Local__MaxFailedAttempts` неудачных попыток входа учетная запись блокируется на `Identity__Local__LockoutDuration` минут.
- При событии блокировки в `IAuditSink` пишется событие типа `lockout`.
- После истечения времени `locked_until` блокировка автоматически снимается при следующей попытке входа (сброс счетчика неудачных попыток).

### 3. Смена пароля и сброс
- Пользователь может сменить пароль при наличии валидной сессии / текущего пароля.
- Администратор может пометить учетную запись флагом `must_change = true`, требуя смены пароля при следующем входе.

### 4. Первичный seed администратора
- При развёртывании seed-job или миграция/команда создают начального администратора (по конфигурации/секретам окружения, например `Identity__Local__AdminPassword`), если он отсутствует.
