# Spec Delta

## MODIFIED Requirements

### Requirement: Способ запуска компонентов ядра

Публичный REST API должен (MUST) запускаться отдельным процессом. Единый фоновый хост должен поддерживать независимый выбор Data Saver, Binding и Interpretation. Запуск Binding и Interpretation сам по себе не должен требовать Kafka. Binding обрабатывает журнал сохранённых событий при включении модуля. Обработка бизнес-событий Interpretation вводится последующим изменением.

#### Scenario: Отдельный запуск API

- **WHEN** оператор запускает публичный REST API
- **THEN** API не активирует Data Saver, Binding или Interpretation

#### Scenario: Выбор обработчиков в локальном контуре

- **WHEN** оператор запускает фоновый хост с выбранными Binding и Interpretation
- **THEN** фоновый хост запускает процессор Binding и регистрирует каркас Interpretation без запуска Data Saver
- **AND** отсутствие Kafka и параметров Data Saver не препятствует запуску

#### Scenario: Отключённый Binding

- **WHEN** Binding не выбран в конфигурации фонового хоста
- **THEN** он не регистрирует фоновые зависимости, не проверяет свои параметры и не читает журнал
