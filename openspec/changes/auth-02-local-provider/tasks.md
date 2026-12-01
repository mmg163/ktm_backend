# Tasks: AUTH-02. Провайдер «локальная БД»

- [x] Зафиксировать пакет `Konscious.Security.Cryptography.Argon2` 1.3.1 в `Directory.Packages.props` и обновить ADR-0001
- [x] Создать миграцию `db/migrations/V007__local_credentials.sql` для таблицы `ktm.local_credentials`
- [x] Добавить `LocalIdentityProvider` и модели `LocalCredentialEntity` в `Ktm.Identity.Infrastructure`
- [x] Реализовать Argon2id хэшерование, проверку паролей и политику блокировки с аудитом `lockout`
- [x] Реализовать механизм seed первого администратора по переменным окружения/секретам
- [x] Написать unit и integration тесты для локального провайдера, блокировки и смены пароля
- [x] Выполнить проверку `dotnet test` и ревью кода (`reviewer`)
