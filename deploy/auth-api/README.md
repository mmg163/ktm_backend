# Развёртывание Ktm.Api

Compose собирает публичный API, накатывает SQL-миграции и включает локальную аутентификацию. Пользователи, роли и области управляются через `/api/v1/admin/*`. Контракты и примеры запросов находятся в [`docs/api/auth.openapi.json`](../../docs/api/auth.openapi.json), [`docs/api/auth-admin.openapi.json`](../../docs/api/auth-admin.openapi.json) и [`docs/api/auth-admin.http`](../../docs/api/auth-admin.http). Интеграция клиента описана в [`src/README.md`](../../src/README.md).

## Подготовка базы

Нужна доступная контейнерам PostgreSQL 16 с TimescaleDB и созданной целевой базой. Инициализируйте её от суперпользователя скриптом [`db/init/001_roles_and_extension.sql`](../../db/init/001_roles_and_extension.sql), предварительно установив расширение TimescaleDB. Назначьте пароли созданным ролям `ktm_migrator` и `ktm_app`. Подробный порядок, требования к правам и обновлению базы приведены в [`db/README.md`](../../db/README.md). Используйте отдельную подготовленную базу для проверки.

Контейнеры должны разрешать имя `DB_HOST` и подключаться к указанным `DB_PORT` и `DB_NAME`. Адрес `localhost` внутри контейнера означает сам контейнер. Для сервера на хосте Docker Desktop можно указать `host.docker.internal`, если доступ разрешён настройками сервера. Мигратор использует параметр `MIGRATE_SSL_MODE`. В текущем `Ktm.Api` отдельный параметр `SslMode` отсутствует, поэтому для внешней БД настройте защищённый сетевой контур и требование TLS на стороне PostgreSQL.

## Конфигурация и секреты

Команды ниже выполняются из `deploy/auth-api` в bash. Создайте локальную конфигурацию и задайте адрес базы, issuer, audience и идентификатор ключа.

```bash
cp .env.example .env
mkdir -p secrets
chmod 0700 secrets
```

Создайте файлы паролей без завершающего перевода строки. В файле ключа допускается завершающий перевод строки. Пароли ролей должны совпадать с настроенными в базе. Файл `jwt_signing_key` содержит Base64 от не менее 32 случайных байт. `bootstrap_password` задаёт начальный пароль локального администратора, используйте минимум восемь символов. Секреты не помещаются в `.env`.

```bash
umask 077
read -rs -p 'Пароль ktm_app: ' value; printf '%s' "$value" > secrets/ktm_app_password; unset value; echo
read -rs -p 'Пароль ktm_migrator: ' value; printf '%s' "$value" > secrets/ktm_migrator_password; unset value; echo
read -rs -p 'Пароль первого администратора: ' value; printf '%s' "$value" > secrets/bootstrap_password; unset value; echo
openssl rand -base64 32 > secrets/jwt_signing_key
sudo chown 1654:1654 secrets/ktm_app_password secrets/ktm_migrator_password secrets/bootstrap_password secrets/jwt_signing_key
sudo chmod 0400 secrets/ktm_app_password secrets/ktm_migrator_password secrets/bootstrap_password secrets/jwt_signing_key
```

UID 1654 используется непривилегированным пользователем образов API и мигратора. На системах с Docker Desktop права bind-mounted файлов зависят от файловой системы хоста. Файлы должны быть читаемы этим пользователем внутри контейнера. `jwt_signing_key` и пароль `ktm_app` нужны каждому запуску API, пароль мигратора нужен при запуске миграций. Храните эти файлы и `.env` вне системы контроля версий.

## Первый запуск и проверка

```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs migrate
docker compose logs api
```

Мигратор использует существующий `deploy/data-saver/migrate/migrate.sh` и запускается первым. API стартует только при успешном завершении миграций. При ошибке смотрите `docker compose logs migrate`, исправьте причину и повторите `docker compose up -d`.

Начальный администратор создаётся при первом запуске API с логином `ADMIN_LOGIN` и паролем из `bootstrap_password`. Если активная локальная учётная запись с этим логином уже существует, bootstrap назначит ей системную роль и сохранит её прежний пароль. Маркер в БД делает операцию одноразовой. Последующие изменения файла или перезапуск не сбрасывают пароль и не восстанавливают снятую роль. После успешного bootstrap можно очистить файл, сохранив его существование для Compose. Для этого измените права, очистите файл, затем верните права на чтение контейнером.

```bash
sudo chmod 0600 secrets/bootstrap_password
sudo sh -c ': > secrets/bootstrap_password'
sudo chmod 0400 secrets/bootstrap_password
```

Пример запроса входа. Вместо значений в угловых скобках используйте созданные учётные данные. Ответ содержит access и refresh токены, значения которых нужно сохранить конфиденциально.

```http
POST /api/v1/auth/login
Content-Type: application/json

{"login":"<ADMIN_LOGIN>","secret":"<пароль администратора>"}
```

Отправьте запрос на `http://127.0.0.1:8080` на сервере. Если `AUTH_API_PORT` изменён, используйте выбранный порт. Для проверки вызывайте `GET /api/v1/auth/me` с заголовком `Authorization: Bearer <accessToken>`. В режиме `Development` доступны `/openapi/v1.json` и Swagger UI. Для создания пользователей и назначения ролей используйте примеры в `docs/api/auth-admin.http`.

По умолчанию порт доступен только на loopback интерфейсе хоста. Для браузера и мобильного клиента настройте HTTPS reverse proxy с одним origin для фронтенда и `/api`, либо отдельно настройте CORS на прокси. В приложении политика CORS для внешнего origin не задана. Передавать пароли и токены с устройства по обычному HTTP нельзя.

## Обновление и эксплуатация

Для обновления получите нужную версию репозитория и выполните команды ниже. Мигратор повторно применяет идемпотентные скрипты до старта нового контейнера.

```bash
docker compose stop api
docker compose run --rm migrate
docker compose up -d --build --no-deps api
```

При изменениях схемы соблюдайте порядок остановки писателей и резервного копирования из `db/README.md`. Сохраняйте одинаковые issuer, audience и ключ между репликами, чтобы уже выданные токены продолжали проверяться. Файл ключа должен содержать прежнее значение при обычном перезапуске.

Таблицы `ktm.departments` и `ktm.employees` заполняет внешняя загрузка с отдельным доступом на запись. Приложение читает справочник и проверяет ссылки на подразделения и сотрудников. До загрузки подразделения назначение области `department` с его UUID вернёт 404.

Политику конфликтов и отдельное утверждение изменяйте через операторскую команду внутри образа. Доступ к файлам секретов и окружению должен быть у оператора. Аргументы выполняются в отдельном контейнере с теми же настройками подключения, запись об операции содержит имя пользователя ОС внутри контейнера. Перед второй командой задайте `USER_ID` равным UUID нужного пользователя.

```bash
docker compose run --rm --no-deps api access-policy set analyst department-manager allowed decision-123
docker compose run --rm --no-deps api access-policy approve "$USER_ID" decision-456 2030-01-01T00:00:00Z
```

У безусловно запрещённой пары системного администратора и топ-менеджмента снять запрет нельзя. Для совмещения системного администратора и службы безопасности требуется отдельное утверждение на конкретного пользователя. Подробные правила описаны в [`docs/adr/0010-identity-access-administration.md`](../../docs/adr/0010-identity-access-administration.md).

Остановка API выполняется командой `docker compose down`. Внешняя база и её данные при этом сохраняются.
