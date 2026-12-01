# Tasks: AUTH-02. Провайдер «локальная БД»

- [ ] Зафиксировать пакет `Konscious.Security.Cryptography.Argon2` 1.3.1 в `Directory.Packages.props` и обновить ADR-0001
- [ ] Создать миграцию `db/migrations/V007__local_credentials.sql` для таблицы `ktm.local_credentials`
- [ ] Добавить `LocalIdentityProvider` и модели `LocalCredentialEntity` в `Ktm.Identity.Infrastructure`
- [ ] Реализовать Argon2id хэшерование, проверку паролей и политику блокировки с аудитом `lockout`
- [ ] Реализовать механизм seed первого администратора по переменным окружения/секретам
- [ ] Написать unit и integration тесты для локального провайдера, блокировки и смены пароля
- [ ] Выполнить проверку `dotnet test` и ревью кода (`reviewer`)
