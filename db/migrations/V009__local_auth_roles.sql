-- BE-01: credential PHC format and primary roles on existing AUTH-05 assignments.
BEGIN;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM ktm.users WHERE provider = 'local'
        GROUP BY lower(login) HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'BE-01: local accounts have case-insensitive login collisions';
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'ktm' AND table_name = 'local_credentials'
          AND column_name = 'password_hash' AND data_type = 'bytea'
    ) THEN
        ALTER TABLE ktm.local_credentials ALTER COLUMN password_hash TYPE text USING (
            format('$argon2id$v=19$m=%s,t=%s,p=%s$%s$%s',
                memory_size, iterations, parallelism,
                rtrim(encode(salt, 'base64'), '='),
                rtrim(encode(password_hash, 'base64'), '='))
        );
        ALTER TABLE ktm.local_credentials DROP COLUMN salt, DROP COLUMN iterations,
            DROP COLUMN memory_size, DROP COLUMN parallelism;
    END IF;
END
$$;

CREATE UNIQUE INDEX IF NOT EXISTS ux_users_local_login_ci
    ON ktm.users (lower(login)) WHERE provider = 'local';

INSERT INTO ktm.access_roles(id, code, display_name)
VALUES ('1e8533ba-2f4d-40e0-8b47-000000000007', 'employee', 'Сотрудник')
ON CONFLICT (id) DO NOTHING;

DO $$
BEGIN
    -- Bootstrap reconstruction runs only during the schema transition. Reapplying
    -- the migration must never restore a primary role revoked after deployment.
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'ktm' AND table_name = 'user_role_assignments' AND column_name = 'is_primary'
    ) THEN
        ALTER TABLE ktm.user_role_assignments ADD COLUMN is_primary boolean NOT NULL DEFAULT false;
        ALTER TABLE ktm.user_role_assignments ADD CONSTRAINT ck_primary_assignment_role_and_scope
            CHECK (NOT is_primary OR (scope_kind = 'global' AND role_id IN (
                '1e8533ba-2f4d-40e0-8b47-000000000001', '1e8533ba-2f4d-40e0-8b47-000000000002',
                '1e8533ba-2f4d-40e0-8b47-000000000004', '1e8533ba-2f4d-40e0-8b47-000000000005',
                '1e8533ba-2f4d-40e0-8b47-000000000007'
            )));

        UPDATE ktm.user_role_assignments assignment SET is_primary = true
        FROM ktm.users u, ktm.local_credentials credential, ktm.access_roles system_role
        WHERE assignment.user_id = u.id AND credential.user_id = u.id
          AND u.provider = 'local' AND u.active
          AND assignment.scope_kind = 'global' AND system_role.id = assignment.role_id AND system_role.active
          AND system_role.id = '1e8533ba-2f4d-40e0-8b47-000000000001'
          AND EXISTS (
              SELECT 1 FROM ktm.audit_events audit
              WHERE audit.action = 'bootstrap.initialize' AND audit.outcome = 'succeeded'
                AND audit.target_type = 'user' AND audit.target_id = u.id::text
          )
          AND (
              SELECT count(DISTINCT permission.permission_code)
              FROM ktm.user_role_assignments assigned
              JOIN ktm.access_roles granting_role ON granting_role.id = assigned.role_id AND granting_role.active
              JOIN ktm.role_permissions permission ON permission.role_id = granting_role.id
              WHERE assigned.user_id = u.id AND assigned.scope_kind = 'global'
                AND permission.permission_code IN ('identity.admin.read', 'identity.admin.users.manage',
                    'identity.admin.roles.manage', 'identity.admin.password.reset')
                AND (granting_role.duty IS DISTINCT FROM 'security' OR EXISTS (
                    SELECT 1 FROM ktm.role_approvals approval
                    WHERE approval.user_id = u.id AND approval.first_duty = 'security'
                      AND approval.second_duty = 'system-administrator'
                      AND (approval.expires_at IS NULL OR approval.expires_at > CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
                ))
          ) = 4;
    END IF;
END
$$;

CREATE UNIQUE INDEX IF NOT EXISTS ux_assignments_primary
    ON ktm.user_role_assignments (user_id) WHERE is_primary;

COMMIT;
