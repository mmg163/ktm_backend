-- AUTH-05 local access administration, directory and transactional audit.
ALTER TABLE ktm.users ADD COLUMN IF NOT EXISTS credential_version bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS ktm.departments (
    id uuid PRIMARY KEY,
    parent_id uuid NULL REFERENCES ktm.departments(id),
    name text NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_departments_parent_id ON ktm.departments(parent_id);
CREATE TABLE IF NOT EXISTS ktm.employees (
    id uuid PRIMARY KEY,
    department_id uuid NOT NULL REFERENCES ktm.departments(id),
    display_name text NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_employees_department_id_id ON ktm.employees(department_id, id);
CREATE TABLE IF NOT EXISTS ktm.audit_events (
    event_id uuid PRIMARY KEY,
    occurred_at timestamp without time zone NOT NULL,
    actor_kind text NULL,
    actor_id text NULL,
    action text NOT NULL,
    target_type text NOT NULL,
    target_id text NULL,
    outcome text NOT NULL,
    trace_id text NOT NULL,
    reason_code text NULL,
    before jsonb NULL,
    after jsonb NULL
);
CREATE INDEX IF NOT EXISTS ix_audit_events_time ON ktm.audit_events (occurred_at DESC, event_id DESC);
CREATE INDEX IF NOT EXISTS ix_audit_events_trace ON ktm.audit_events (trace_id, occurred_at DESC, event_id DESC);
CREATE TABLE IF NOT EXISTS ktm.access_roles (
    id uuid PRIMARY KEY,
    code text NOT NULL UNIQUE,
    display_name text NOT NULL,
    active boolean NOT NULL DEFAULT true,
    duty text NULL
);
CREATE TABLE IF NOT EXISTS ktm.role_permissions (
    role_id uuid NOT NULL REFERENCES ktm.access_roles(id),
    permission_code text NOT NULL,
    PRIMARY KEY (role_id, permission_code)
);
CREATE TABLE IF NOT EXISTS ktm.user_role_assignments (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES ktm.users(id),
    role_id uuid NOT NULL REFERENCES ktm.access_roles(id),
    scope_kind text NOT NULL CHECK (scope_kind IN ('global', 'department')),
    scope_id uuid NULL REFERENCES ktm.departments(id),
    CHECK ((scope_kind = 'global' AND scope_id IS NULL) OR (scope_kind = 'department' AND scope_id IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_assignments_global ON ktm.user_role_assignments(user_id, role_id) WHERE scope_kind = 'global';
CREATE UNIQUE INDEX IF NOT EXISTS ux_assignments_department ON ktm.user_role_assignments(user_id, role_id, scope_id) WHERE scope_kind = 'department';
CREATE INDEX IF NOT EXISTS ix_assignments_role ON ktm.user_role_assignments(role_id, user_id);
CREATE TABLE IF NOT EXISTS ktm.role_conflicts (
    first_duty text NOT NULL,
    second_duty text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('forbidden','requires_approval','allowed')),
    decision_id text NULL,
    PRIMARY KEY (first_duty, second_duty),
    CHECK (first_duty < second_duty)
);
CREATE TABLE IF NOT EXISTS ktm.role_approvals (
    user_id uuid NOT NULL REFERENCES ktm.users(id),
    first_duty text NOT NULL,
    second_duty text NOT NULL,
    decision_id text NOT NULL,
    expires_at timestamp without time zone NULL,
    PRIMARY KEY (user_id, first_duty, second_duty),
    FOREIGN KEY (first_duty, second_duty) REFERENCES ktm.role_conflicts(first_duty,second_duty)
);
CREATE TABLE IF NOT EXISTS ktm.access_serialization (id integer PRIMARY KEY CHECK (id = 1));
ALTER TABLE ktm.access_serialization ADD COLUMN IF NOT EXISTS bootstrap_completed boolean NOT NULL DEFAULT false;
INSERT INTO ktm.access_serialization(id) VALUES (1) ON CONFLICT DO NOTHING;
INSERT INTO ktm.role_conflicts(first_duty,second_duty,mode) VALUES
    ('system-administrator','top-management','forbidden'),
    ('security','system-administrator','requires_approval'),
    ('department-manager','hr','forbidden'),
    ('analyst','department-manager','forbidden')
ON CONFLICT DO NOTHING;
INSERT INTO ktm.access_roles(id,code,display_name,duty) VALUES
    ('1e8533ba-2f4d-40e0-8b47-000000000001','system-administrator','Системный администратор','system-administrator'),
    ('1e8533ba-2f4d-40e0-8b47-000000000002','top-management','Топ-менеджмент','top-management'),
    ('1e8533ba-2f4d-40e0-8b47-000000000003','security','Служба безопасности','security'),
    ('1e8533ba-2f4d-40e0-8b47-000000000004','department-manager','Руководитель подразделения','department-manager'),
    ('1e8533ba-2f4d-40e0-8b47-000000000005','hr','Кадровая служба','hr'),
    ('1e8533ba-2f4d-40e0-8b47-000000000006','analyst','Аналитик','analyst')
ON CONFLICT DO NOTHING;
INSERT INTO ktm.role_permissions(role_id,permission_code) SELECT '1e8533ba-2f4d-40e0-8b47-000000000001'::uuid, code FROM (VALUES
    ('identity.admin.read'),('identity.admin.users.manage'),('identity.admin.roles.manage'),('identity.admin.password.reset'),('identity.audit.read'),('directory.employees.read')
) AS permissions(code)
WHERE NOT (SELECT bootstrap_completed FROM ktm.access_serialization WHERE id = 1)
ON CONFLICT DO NOTHING;
GRANT SELECT, INSERT, UPDATE, DELETE ON ktm.access_roles, ktm.role_permissions, ktm.user_role_assignments, ktm.role_conflicts, ktm.role_approvals TO ktm_app;
GRANT SELECT, UPDATE ON ktm.access_serialization TO ktm_app;
REVOKE INSERT, DELETE ON ktm.access_serialization FROM ktm_app;
REVOKE INSERT, UPDATE, DELETE ON ktm.departments, ktm.employees FROM ktm_app;
GRANT SELECT ON ktm.departments, ktm.employees TO ktm_app;
REVOKE UPDATE, DELETE ON ktm.audit_events FROM ktm_app;
GRANT SELECT, INSERT ON ktm.audit_events TO ktm_app;
