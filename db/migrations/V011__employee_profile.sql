BEGIN;

ALTER TABLE ktm.employees
    ADD COLUMN IF NOT EXISTS duplicate_of uuid REFERENCES ktm.employees(id),
    ADD COLUMN IF NOT EXISTS archive_reason text;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'ktm.employees'::regclass
          AND conname = 'ck_employees_duplicate_of_not_self'
    ) THEN
        ALTER TABLE ktm.employees ADD CONSTRAINT ck_employees_duplicate_of_not_self
            CHECK (duplicate_of IS NULL OR duplicate_of <> id);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS ix_employees_duplicate_of
    ON ktm.employees (duplicate_of) WHERE duplicate_of IS NOT NULL;

CREATE TABLE IF NOT EXISTS ktm.employee_profile_fields (
    employee_id uuid PRIMARY KEY REFERENCES ktm.employees(id),
    hire_date date,
    work_email text,
    work_phone text,
    workplace text CHECK (char_length(workplace) <= 200),
    supervisor_employee_id uuid REFERENCES ktm.employees(id),
    note text CHECK (char_length(note) <= 1000),
    extra jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(extra) = 'object'),
    updated_at timestamp without time zone NOT NULL,
    updated_by uuid
);

GRANT SELECT, INSERT, UPDATE ON ktm.employee_profile_fields TO ktm_app;

COMMIT;
