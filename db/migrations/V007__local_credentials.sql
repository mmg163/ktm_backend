-- Local credentials table for AUTH-02 provider using Argon2id.
CREATE TABLE IF NOT EXISTS ktm.local_credentials (
    user_id uuid PRIMARY KEY REFERENCES ktm.users(id) ON DELETE CASCADE,
    password_hash bytea NOT NULL,
    salt bytea NOT NULL,
    iterations integer NOT NULL,
    memory_size integer NOT NULL,
    parallelism integer NOT NULL,
    must_change boolean NOT NULL DEFAULT false,
    failed_attempts integer NOT NULL DEFAULT 0,
    locked_until timestamp without time zone NULL,
    password_changed_at timestamp without time zone NOT NULL
);

GRANT SELECT, INSERT, UPDATE, DELETE ON ktm.local_credentials TO ktm_app;
