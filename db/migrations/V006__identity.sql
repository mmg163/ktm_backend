-- Identity tables use UTC calendar values in timestamp without time zone (ADR-0007).
CREATE TABLE IF NOT EXISTS ktm.users (
    id uuid PRIMARY KEY,
    login text NOT NULL,
    provider text NOT NULL,
    external_id text NOT NULL,
    display_name text NOT NULL,
    groups text[] NOT NULL DEFAULT '{}'::text[],
    employee_id uuid NULL,
    active boolean NOT NULL DEFAULT true,
    last_login_at timestamp without time zone NULL,
    UNIQUE (provider, external_id),
    UNIQUE (provider, login)
);

CREATE TABLE IF NOT EXISTS ktm.refresh_tokens (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES ktm.users(id),
    family_id uuid NOT NULL,
    token_hash bytea NOT NULL UNIQUE,
    created_at timestamp without time zone NOT NULL,
    expires_at timestamp without time zone NOT NULL,
    revoked_at timestamp without time zone NULL,
    replaced_by_id uuid NULL REFERENCES ktm.refresh_tokens(id)
);

CREATE INDEX IF NOT EXISTS ix_refresh_tokens_family_id ON ktm.refresh_tokens (family_id);
GRANT SELECT, INSERT, UPDATE ON ktm.users, ktm.refresh_tokens TO ktm_app;
