# Подготовка справочника Directory

Выгрузка мэппинга должна содержать листы «Справочник КТМ» и «Справочник СКУД». Если лист «Сотрудники» расположен в другом файле, передайте его через `--employees`. Через `--pilot` можно передать выгрузку пилотной группы.

```powershell
python scripts/directory/xlsx_to_csv.py --mapping mapping.xlsx --employees employees.xlsx --pilot pilot.xlsx --output db/seed/directory
```

Конвертер сохраняет строки табельных номеров и ведущие нули из числового формата Excel вида `00000`. Для пробного запуска используйте `employees.sample.csv` с синтетическими сотрудниками. В соответствующем пробном справочнике должны существовать подразделения 1 и 2. Для загрузки скопируйте образец как `employees.csv`.

Передайте реальные CSV на сервер согласованным каналом и укажите папку через `--path` или `Directory__Seed__Path`. Сначала выполните пробную загрузку и проверьте отчёт.

```powershell
dotnet Ktm.Api.dll import-directory --path db/seed/directory --dry-run
dotnet Ktm.Api.dll import-directory --path db/seed/directory --pilot-file db/seed/directory/pilot.csv
```

## Привязка персон СКУД

Для разовой синхронизации выполните `dotnet Ktm.Api.dll --link-skud`. Адрес адаптера задаётся через `Skud__AdapterBaseUrl`.

Для фоновой синхронизации в контейнере `Ktm.HostedServices` задайте `HostedServices__Directory__Enabled=true`, `Ktm__Directory__Postgres__Host`, `Ktm__Directory__Postgres__Database` и `Ktm__Directory__Postgres__Password_FILE` с путём к смонтированному секрету. `Ktm__Directory__Postgres__Username` по умолчанию равен `ktm_app`, порт задаётся через `Ktm__Directory__Postgres__Port` и по умолчанию равен `5432`. В `Skud__AdapterBaseUrl` укажите адрес адаптера, доступный из контейнера.

Линкер выполняет один цикл при старте и затем запускается каждые 10 минут. Автосоздание сотрудников отключено по умолчанию во всех окружениях для фонового и ручного запуска. Чтобы разрешить создание сотрудников, которых не удалось сопоставить, задайте `Directory__Skud__AutoCreate=true`.

При ошибке получения страниц команда завершится с кодом 1. В `directory_import_runs` сохраняется отчёт с причиной ошибки. Фоновый линкер повторит загрузку на следующем цикле.
