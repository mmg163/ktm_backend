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

Запустите один цикл командой dotnet Ktm.Api.dll --link-skud. Адрес адаптера задаётся через Skud__AdapterBaseUrl. Для фонового запуска в Ktm.HostedServices установите HostedServices__Directory__Enabled=true и параметры PostgreSQL в Ktm__Directory__Postgres__*. Фоновый линкер выполняет один цикл при старте и затем запускается каждые 10 минут. Directory__Skud__AutoCreate включает создание сотрудников, которых не удалось найти в Directory. По умолчанию оно включено в Development.

При ошибке получения страниц команда завершится с кодом 1. В directory_import_runs сохраняется отчёт с причиной ошибки. Фоновый линкер повторит загрузку на следующем цикле.
