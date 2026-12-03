# Совместное развёртывание backend

Compose запускает отдельные контейнеры `api` и `data-saver` после успешного выполнения общего контейнера `migrate`. PostgreSQL с TimescaleDB и Kafka должны быть доступны извне Compose. Binding и Interpretation в этом развёртывании выключены.

Команды выполняются из `deploy/backend` в bash. Для сборки нужен весь репозиторий и Docker Compose.

## Подготовка PostgreSQL и Kafka

Подготовьте PostgreSQL 16 с TimescaleDB и целевую базу. Администратор устанавливает расширение TimescaleDB в базе, выполняет от суперпользователя `db/init/001_roles_and_extension.sql` и задаёт пароли ролям `ktm_migrator` и `ktm_app`. Подробный порядок, требования к правам и обновлению базы приведены в [db/README.md](../../db/README.md). На первом запуске `migrate` применит `db/migrations/V*.sql` под ролью `ktm_migrator`, приложения подключаются как `ktm_app`.

Создайте топики Kafka до запуска DataSaver. Для стандартного набора используются `ktm.events.raw.skud`, `ktm.events.raw.cv`, `ktm.events.raw.1c-do`, `ktm.events.rejected` и `ktm.events.dlq`. Пример создания с тремя партициями, сроками хранения и локальным коэффициентом репликации находится в [init-topics.sh](../local/init-topics.sh). На целевом кластере используйте доступный адрес брокера и подходящий коэффициент репликации. Топики должны соответствовать значениям `DataSaver__Kafka__Topic`, `RejectedTopic` и `DlqTopic`. Для доступа и параметров Kafka см. [руководство DataSaver](../../docs/manuals/data-saver.md).

Адреса БД и брокеров в конфигурации должны быть доступны из контейнеров. `localhost` внутри контейнера указывает на сам контейнер. Для сервера на хосте Docker Desktop можно использовать `host.docker.internal`, если сервер разрешает подключение. Для Kafka также должны быть доступны адреса, которые брокер возвращает в `advertised.listeners`.

## Конфигурация и секреты

```bash
cp .env.example .env
cp data-saver.env.example .env.data-saver
mkdir -p secrets
chmod 0700 secrets
```

В `.env` задайте общие `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_SSL_MODE`, а также `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_KEY_ID` и при необходимости порт API. `DB_SSL_MODE` используется мигратором и DataSaver. В `Ktm.Api` отдельный параметр `SslMode` отсутствует, для внешней БД настройте защищённый сетевой контур и требование TLS на стороне PostgreSQL.

В `.env.data-saver` задайте адрес брокера и топики, при необходимости перенесите другие `DataSaver__*` из действующей конфигурации. Общие `DataSaver__Postgres__Host`, `Port`, `Database`, `SslMode`, `Username` и `PasswordFile` задаются Compose и переопределяют значения из этого файла. Удалите `DataSaver__Postgres__Password`, если он там есть. Значения флагов `HostedServices__*` также задаёт Compose. Не помещайте пароли в файлы окружения.

Для Kafka SASL создайте `secrets/kafka_sasl_password` с правами и владельцем как у остальных секретов. Добавьте в `.env.data-saver` настройки `DataSaver__Kafka__SecurityProtocol`, `DataSaver__Kafka__SaslMechanism`, `DataSaver__Kafka__SaslUsername` и `DataSaver__Kafka__SaslPasswordFile=/run/secrets/kafka_sasl_password`. Создайте рядом с основным Compose файл `.env.sasl.compose.yml` со следующим содержимым:

```yaml
services:
  data-saver:
    secrets:
      - kafka_sasl_password
secrets:
  kafka_sasl_password:
    file: ./secrets/kafka_sasl_password
```

При SASL во всех командах ниже используйте `docker compose -f docker-compose.yml -f .env.sasl.compose.yml` вместо `docker compose`. Оба файла окружения и файл override исключены из Git.

Создайте файлы секретов без завершающего перевода строки. Пароли ролей должны совпадать с настроенными в БД. Ключ JWT должен содержать Base64 от не менее 32 случайных байт. Bootstrap-пароль задаёт начальный пароль локального администратора, минимум восемь символов.

```bash
umask 077
read -rs -p 'Пароль ktm_app: ' value; printf '%s' "$value" > secrets/ktm_app_password; unset value; echo
read -rs -p 'Пароль ktm_migrator: ' value; printf '%s' "$value" > secrets/ktm_migrator_password; unset value; echo
read -rs -p 'Пароль первого администратора: ' value; printf '%s' "$value" > secrets/bootstrap_password; unset value; echo
openssl rand -base64 32 > secrets/jwt_signing_key
sudo chown 1654:1654 secrets/ktm_app_password secrets/ktm_migrator_password secrets/bootstrap_password secrets/jwt_signing_key
sudo chmod 0400 secrets/ktm_app_password secrets/ktm_migrator_password secrets/bootstrap_password secrets/jwt_signing_key
```

Секрет мигратора доступен `migrate`, bootstrap — `api`. Оба приложения используют пароль `ktm_app` и общий ключ JWT. На Docker Desktop права bind-mounted файлов зависят от файловой системы хоста. Файлы должны быть читаемы пользователем контейнера. После успешного bootstrap файл `bootstrap_password` можно очистить, сохранив сам файл для монтирования. Повторный запуск не сбрасывает пароль администратора. Подробности и примеры Auth API находятся в [инструкции API](../auth-api/README.md).

## Запуск и проверка

```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs migrate
docker compose logs api
docker compose logs data-saver
```

`migrate` должен завершиться с кодом 0. При ошибке исправьте причину по его логу и повторите `docker compose up -d`. API доступен на `127.0.0.1:8080` или на указанном в `.env` порту. Проверьте `POST /api/v1/auth/login` и `GET /api/v1/auth/me` по [примеру проверки API](../auth-api/README.md#первый-запуск-и-проверка). Для доступа с других устройств используйте HTTPS reverse proxy. Политика CORS для внешнего origin в приложении не задана.

Docker healthcheck DataSaver проверяет `/health/live`. Для проверки готовности Kafka и БД запросите `/health/ready` внутри контейнера:

```bash
docker compose exec data-saver bash -c 'exec 3<>/dev/tcp/127.0.0.1/${DataSaver__Health__Port:-8080}; printf "GET /health/ready HTTP/1.0\r\nHost: localhost\r\n\r\n" >&3; cat <&3'
```

Статус `healthy` означает успешный liveness, а готовность проверяется отдельно. Docker не перезапускает контейнер только из-за статуса `unhealthy`. Порт DataSaver доступен внутри сети Compose. Для операций `/admin/v1/reprocessing/jobs*` используйте access-токен администратора KTM API. Служебную админку держите во внутреннем контуре. При изменении `DataSaver__Shutdown__TimeoutSeconds` увеличьте `stop_grace_period` с учётом дополнительного времени остановки.

## Переход с отдельных Compose

1. Подготовьте `.env`, `.env.data-saver` и файлы секретов. Скопируйте прежний JWT-ключ и сохраните `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_KEY_ID`, чтобы действующие токены продолжили проверяться. Используйте тот же пароль роли `ktm_app` для обоих приложений. Перенесите настройки Kafka, включая имя группы и топики, чтобы сохранить позицию потребления. Убедитесь, что оба старых приложения использовали целевую общую БД.
2. Остановите прежние сервисы API и DataSaver из соответствующих каталогов `deploy/auth-api` и `deploy/data-saver` командами `docker compose stop api` и `docker compose stop data-saver`. При изменениях схемы соблюдайте порядок остановки писателей и резервного копирования из [db/README.md](../../db/README.md).
3. Из `deploy/backend` выполните команды запуска и проверки выше. Одновременный запуск старого и нового DataSaver с одной группой Kafka перераспределит партиции, поэтому переключайте их последовательно.

## Обновление и остановка

Получите нужную версию репозитория и при изменениях схемы остановите все писатели и выполните резервное копирование согласно [db/README.md](../../db/README.md). Затем из `deploy/backend` выполните:

```bash
docker compose stop api data-saver && \
  docker compose run --rm migrate && \
  docker compose up -d --build --no-deps api data-saver
docker compose ps -a
```

Запускайте приложения после успешного завершения мигратора. Для остановки текущего развёртывания используйте `docker compose down`. Внешние PostgreSQL и Kafka сохраняются.

Операторская команда управления политикой доступа работает с теми же настройками API:

```bash
docker compose run --rm --no-deps api access-policy set analyst department-manager allowed decision-123
docker compose run --rm --no-deps api access-policy approve "$USER_ID" decision-456 2030-01-01T00:00:00Z
```

Перед второй командой задайте `USER_ID`. Правила политики описаны в [ADR-0010](../../docs/adr/0010-identity-access-administration.md).
