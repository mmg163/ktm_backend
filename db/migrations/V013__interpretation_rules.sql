-- BE-07. Versioned interpretation rules; execute as ktm_migrator.
BEGIN;

CREATE SEQUENCE IF NOT EXISTS ktm.interpretation_rule_code_seq;

CREATE TABLE IF NOT EXISTS ktm.interpretation_rules (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code text NOT NULL UNIQUE,
    kind text NOT NULL CHECK (kind IN ('system', 'scoring')),
    current_version integer NOT NULL CHECK (current_version > 0),
    enabled boolean NOT NULL,
    created_at timestamp without time zone NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    created_by uuid NULL REFERENCES ktm.users(id)
);

CREATE TABLE IF NOT EXISTS ktm.interpretation_rule_versions (
    rule_id uuid NOT NULL REFERENCES ktm.interpretation_rules(id),
    version integer NOT NULL CHECK (version > 0),
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 120),
    category text NULL CHECK (category IN ('presence', 'execution', 'access')),
    source text NULL CHECK (source IN ('skud', 'cv', '1c-do')),
    condition_type text NULL,
    condition jsonb NULL,
    params jsonb NOT NULL DEFAULT '{}'::jsonb,
    action_kind text NOT NULL CHECK (action_kind IN ('score', 'signal', 'incident')),
    weight_points numeric(5,2) NULL CHECK (weight_points IS NULL OR weight_points BETWEEN 0 AND 100),
    auto_confirm boolean NOT NULL DEFAULT false,
    severity text NOT NULL DEFAULT 'medium' CHECK (severity IN ('observation', 'low', 'medium', 'high', 'critical')),
    scope_department_ids jsonb NOT NULL CHECK (jsonb_typeof(scope_department_ids) = 'array' AND scope_department_ids <> '[]'::jsonb),
    scope_role_ids jsonb NOT NULL CHECK (jsonb_typeof(scope_role_ids) = 'array' AND scope_role_ids <> '[]'::jsonb),
    valid_from date NULL,
    valid_to date NULL,
    retroactive boolean NOT NULL DEFAULT false,
    refs jsonb NOT NULL DEFAULT '{}'::jsonb,
    enabled boolean NOT NULL,
    change_action text NOT NULL CHECK (change_action IN ('create', 'copy', 'update', 'toggle', 'seed')),
    changes jsonb NOT NULL DEFAULT '[]'::jsonb,
    changed_by uuid NULL REFERENCES ktm.users(id),
    changed_at timestamp without time zone NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    PRIMARY KEY (rule_id, version),
    CHECK (valid_to IS NULL OR valid_from IS NULL OR valid_to >= valid_from),
    CHECK (jsonb_typeof(params) = 'object'),
    CHECK (jsonb_typeof(refs) = 'object'),
    CHECK (jsonb_typeof(changes) = 'array'),
    CHECK (condition IS NULL OR jsonb_typeof(condition) = 'object')
);

CREATE INDEX IF NOT EXISTS ix_rule_versions_changed ON ktm.interpretation_rule_versions (changed_at DESC);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'ktm.interpretation_rule_versions'::regclass
                   AND tgname = 'trg_interpretation_rule_versions_immutable' AND NOT tgisinternal) THEN
        CREATE TRIGGER trg_interpretation_rule_versions_immutable
            BEFORE UPDATE OR DELETE ON ktm.interpretation_rule_versions
            FOR EACH ROW EXECUTE FUNCTION ktm.forbid_modify();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'ktm.interpretation_rule_versions'::regclass
                   AND tgname = 'trg_interpretation_rule_versions_no_truncate' AND NOT tgisinternal) THEN
        CREATE TRIGGER trg_interpretation_rule_versions_no_truncate
            BEFORE TRUNCATE ON ktm.interpretation_rule_versions
            FOR EACH STATEMENT EXECUTE FUNCTION ktm.forbid_modify();
    END IF;
END
$$;

-- Only newly inserted rules receive version 1. Replaying a migration never replaces a saved snapshot.
WITH seed (code, kind, name, category, source, condition_type, condition, params, weight_points,
           severity, enabled, description, engine_ref, demo_flags) AS (
    VALUES
    ('ALL-05', 'scoring', 'Опоздание на смену (СКУД)', 'presence', 'skud', 'late_arrival',
     '{"fieldId":"lateMinutes","operator":"gt","threshold":5,"unit":"мин"}'::jsonb,
     '{"shift":{"mode":"schedule"},"category":"auto","checkEarlyLeave":false}'::jsonb, 2::numeric,
     'low', true, NULL, 'ALL-12', true),
    ('ALL-01', 'scoring', 'Просрочка задачи (1С:ДО)', 'execution', '1c-do', 'task_overdue',
     '{"fieldId":"overdueMinutes","operator":"gt","threshold":0,"unit":"мин"}'::jsonb,
     '{"graceMin":0}'::jsonb, 3::numeric, 'medium', true, NULL, NULL, true),
    ('CV-01', 'scoring', 'Отсутствие на рабочем месте (видео)', 'presence', 'cv', 'absence_on_workplace',
     '{"fieldId":"absenceMinutes","operator":"gt","threshold":15,"unit":"мин"}'::jsonb,
     '{"workHoursOnly":true,"minGapToMergeMin":2}'::jsonb, 3::numeric, 'medium', false, NULL, NULL, true),
    ('ALL-02', 'scoring', 'Задача снята постановщиком', 'execution', '1c-do', 'task_cancelled_by_author',
     NULL::jsonb, '{}'::jsonb, 0::numeric, 'observation', true,
     'При отмене задачи постановщиком аннулировать влияние просрочки и записать производственную причину.', NULL, false),
    ('SYS-01', 'system', 'Недоступность источника', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Источник недоступен более 2 часов. Создать технический кейс, исключить период из расчёта показателей и уведомить администратора.', NULL, false),
    ('SYS-02', 'system', 'Невалидное событие', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Событие не прошло валидацию. Поместить его в карантин и журнал ошибок без персонального отклонения.', NULL, false),
    ('SYS-03', 'system', 'Дубликат события', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Источник повторно доставил событие с тем же ключом. Обработать идемпотентно без второго факта или сигнала.', NULL, false),
    ('SYS-04', 'system', 'Неоднозначная привязка', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Событие нельзя однозначно связать с сотрудником. Создать запрос на уточнение, не назначать событие до разрешения.', NULL, false),
    ('SYS-05', 'system', 'Недостоверные данные', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Источник пометил данные недостоверными. Понизить доверие, заблокировать негативный вывод и запросить проверку.', NULL, false),
    ('SYS-06', 'system', 'Конфликт источников', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Источники дают противоречивые сведения. Создать кейс и назначить ответственного без автоматического негативного вывода.', NULL, false),
    ('SYS-07', 'system', 'Длительное отсутствие', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Командировка, обучение или длительный больничный свыше 30 дней. Приостановить профилирование и начисление баллов, сохранить технические события.', NULL, false),
    ('SYS-08', 'system', 'Несколько обязанностей по событию', NULL, NULL, NULL, NULL::jsonb, '{}'::jsonb, 0::numeric,
     'observation', true, 'Одно корневое событие связано с несколькими обязанностями. Объединить сигналы в один кейс и применить одно наиболее специфичное влияние.', NULL, false)
), inserted AS (
    INSERT INTO ktm.interpretation_rules (code, kind, current_version, enabled)
    SELECT code, kind, 1, enabled FROM seed
    ON CONFLICT (code) DO NOTHING
    RETURNING id, code
)
INSERT INTO ktm.interpretation_rule_versions
    (rule_id, version, name, category, source, condition_type, condition, params, action_kind, weight_points,
     auto_confirm, severity, scope_department_ids, scope_role_ids, retroactive, refs, enabled, change_action)
SELECT inserted.id, 1, seed.name, seed.category, seed.source, seed.condition_type, seed.condition, seed.params,
       'score', seed.weight_points,
       seed.demo_flags AND COALESCE(current_setting('ktm.interpretation_rules_demo_seed', true) = 'on', false),
       seed.severity, '["*"]'::jsonb, '["*"]'::jsonb,
       seed.demo_flags AND COALESCE(current_setting('ktm.interpretation_rules_demo_seed', true) = 'on', false),
       jsonb_strip_nulls(jsonb_build_object('description', seed.description, 'engineDoc', seed.engine_ref)),
       seed.enabled, 'seed'
FROM inserted JOIN seed ON seed.code = inserted.code;

REVOKE ALL ON ktm.interpretation_rules, ktm.interpretation_rule_versions FROM PUBLIC, ktm_app;
GRANT SELECT, INSERT, UPDATE ON ktm.interpretation_rules TO ktm_app;
GRANT SELECT, INSERT ON ktm.interpretation_rule_versions TO ktm_app;
REVOKE ALL ON SEQUENCE ktm.interpretation_rule_code_seq FROM PUBLIC, ktm_app;
GRANT USAGE, SELECT ON SEQUENCE ktm.interpretation_rule_code_seq TO ktm_app;

COMMIT;
