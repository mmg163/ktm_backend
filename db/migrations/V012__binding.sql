BEGIN;

CREATE TABLE IF NOT EXISTS ktm.event_bindings (
    event_id uuid NOT NULL,
    occurred_at timestamp without time zone NOT NULL,
    version integer NOT NULL DEFAULT 1 CHECK (version > 0),
    status text NOT NULL CHECK (status IN ('bound', 'ambiguous', 'unmatched')),
    employee_id uuid REFERENCES ktm.employees(id),
    candidate_employee_ids uuid[],
    rule_kind text NOT NULL CHECK (rule_kind IN ('identifier', 'device_rule', 'none')),
    rule_id uuid,
    reason text NOT NULL,
    bound_at timestamp without time zone NOT NULL,
    binder_version smallint NOT NULL DEFAULT 1,
    CONSTRAINT pk_event_bindings PRIMARY KEY (event_id, occurred_at, version),
    CONSTRAINT ck_event_bindings_employee CHECK ((status = 'bound') = (employee_id IS NOT NULL)),
    CONSTRAINT ck_event_bindings_candidates CHECK (status = 'ambiguous' OR candidate_employee_ids IS NULL OR cardinality(candidate_employee_ids) = 0)
);
SELECT create_hypertable('ktm.event_bindings', 'occurred_at',
    chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS ix_event_bindings_employee_time ON ktm.event_bindings (employee_id, occurred_at) WHERE status = 'bound';
CREATE INDEX IF NOT EXISTS ix_event_bindings_status_time ON ktm.event_bindings (status, occurred_at) WHERE status <> 'bound';
CREATE INDEX IF NOT EXISTS ix_events_received_id ON ktm.events (received_at, event_id);

CREATE OR REPLACE VIEW ktm.event_bindings_current AS
SELECT DISTINCT ON (event_id, occurred_at) * FROM ktm.event_bindings
ORDER BY event_id, occurred_at, version DESC;

CREATE TABLE IF NOT EXISTS ktm.binding_rules (
    rule_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL,
    source text NOT NULL CHECK (source IN ('skud', 'cv', '1c-do', 'isecure')),
    device_id text NOT NULL,
    workplace_label text,
    valid_from timestamp without time zone NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    valid_to timestamp without time zone,
    is_active boolean NOT NULL DEFAULT true,
    created_by uuid,
    created_at timestamp without time zone NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    updated_at timestamp without time zone NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);
CREATE INDEX IF NOT EXISTS ix_binding_rules_source_device ON ktm.binding_rules (source, device_id) WHERE is_active;
CREATE TABLE IF NOT EXISTS ktm.binding_rule_employees (
    rule_id uuid NOT NULL REFERENCES ktm.binding_rules(rule_id) ON DELETE CASCADE,
    employee_id uuid NOT NULL REFERENCES ktm.employees(id),
    PRIMARY KEY (rule_id, employee_id)
);
CREATE TABLE IF NOT EXISTS ktm.binding_state (
    worker text PRIMARY KEY,
    received_at timestamp without time zone,
    event_id uuid,
    rebind_from timestamp without time zone,
    rebind_generation bigint NOT NULL DEFAULT 0,
    rebind_processing_generation bigint,
    rebind_cursor_occurred_at timestamp without time zone,
    rebind_cursor_event_id uuid,
    updated_at timestamp without time zone NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    CONSTRAINT ck_binding_state_cursor CHECK ((received_at IS NULL) = (event_id IS NULL)),
    CONSTRAINT ck_binding_state_rebind_cursor CHECK ((rebind_cursor_occurred_at IS NULL) = (rebind_cursor_event_id IS NULL))
);
INSERT INTO ktm.binding_state (worker) VALUES ('binding') ON CONFLICT (worker) DO NOTHING;

CREATE OR REPLACE FUNCTION ktm.signal_binding_rebind(affected_at timestamp without time zone) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO ktm.binding_state (worker, rebind_from, rebind_generation, updated_at)
    VALUES ('binding', affected_at, 1, now() AT TIME ZONE 'utc')
    ON CONFLICT (worker) DO UPDATE SET
        rebind_from = LEAST(ktm.binding_state.rebind_from, EXCLUDED.rebind_from),
        rebind_generation = ktm.binding_state.rebind_generation + 1,
        updated_at = EXCLUDED.updated_at;
$$;

CREATE OR REPLACE FUNCTION ktm.binding_identifier_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE affected timestamp without time zone;
BEGIN
    IF TG_OP = 'INSERT' THEN
        affected := NEW.valid_from;
    ELSIF TG_OP = 'DELETE' THEN
        affected := OLD.valid_from;
    ELSIF (OLD.employee_id, OLD.source, OLD.external_id, OLD.valid_from) IS NOT DISTINCT FROM
          (NEW.employee_id, NEW.source, NEW.external_id, NEW.valid_from) THEN
        IF OLD.valid_to IS NOT DISTINCT FROM NEW.valid_to THEN RETURN NEW; END IF;
        affected := COALESCE(LEAST(OLD.valid_to, NEW.valid_to), OLD.valid_from);
    ELSE
        affected := LEAST(OLD.valid_from, NEW.valid_from);
    END IF;
    PERFORM ktm.signal_binding_rebind(affected);
    RETURN COALESCE(NEW, OLD);
END $$;
CREATE OR REPLACE TRIGGER trg_binding_identifier_changed
AFTER INSERT OR UPDATE OR DELETE ON ktm.employee_identifiers
FOR EACH ROW EXECUTE FUNCTION ktm.binding_identifier_changed();

CREATE OR REPLACE FUNCTION ktm.binding_rule_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE affected timestamp without time zone;
BEGIN
    IF TG_OP = 'INSERT' THEN affected := NEW.valid_from;
    ELSIF TG_OP = 'DELETE' THEN affected := OLD.valid_from;
    ELSE
        IF (OLD.source, OLD.device_id, OLD.valid_from, OLD.valid_to, OLD.is_active) IS NOT DISTINCT FROM
           (NEW.source, NEW.device_id, NEW.valid_from, NEW.valid_to, NEW.is_active) THEN RETURN NEW; END IF;
        affected := LEAST(OLD.valid_from, NEW.valid_from);
    END IF;
    PERFORM ktm.signal_binding_rebind(affected);
    RETURN COALESCE(NEW, OLD);
END $$;
CREATE OR REPLACE TRIGGER trg_binding_rule_changed
AFTER INSERT OR UPDATE OR DELETE ON ktm.binding_rules
FOR EACH ROW EXECUTE FUNCTION ktm.binding_rule_changed();

CREATE OR REPLACE FUNCTION ktm.binding_rule_employee_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE affected timestamp without time zone;
BEGIN
    IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NEW; END IF;
    SELECT min(valid_from) INTO affected FROM ktm.binding_rules
    WHERE rule_id IN (CASE WHEN TG_OP <> 'INSERT' THEN OLD.rule_id END,
                      CASE WHEN TG_OP <> 'DELETE' THEN NEW.rule_id END);
    IF affected IS NOT NULL THEN PERFORM ktm.signal_binding_rebind(affected); END IF;
    RETURN COALESCE(NEW, OLD);
END $$;
CREATE OR REPLACE TRIGGER trg_binding_rule_employee_changed
AFTER INSERT OR UPDATE OR DELETE ON ktm.binding_rule_employees
FOR EACH ROW EXECUTE FUNCTION ktm.binding_rule_employee_changed();

CREATE OR REPLACE TRIGGER trg_event_bindings_immutable BEFORE UPDATE OR DELETE ON ktm.event_bindings
FOR EACH ROW EXECUTE FUNCTION ktm.forbid_modify();
CREATE OR REPLACE TRIGGER trg_event_bindings_no_truncate BEFORE TRUNCATE ON ktm.event_bindings
FOR EACH STATEMENT EXECUTE FUNCTION ktm.forbid_modify();

REVOKE ALL ON ktm.event_bindings, ktm.event_bindings_current, ktm.binding_rules, ktm.binding_rule_employees, ktm.binding_state FROM PUBLIC, ktm_app;
GRANT SELECT, INSERT ON ktm.event_bindings TO ktm_app;
GRANT SELECT ON ktm.event_bindings_current TO ktm_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ktm.binding_rules, ktm.binding_rule_employees TO ktm_app;
GRANT SELECT, INSERT, UPDATE ON ktm.binding_state TO ktm_app;
COMMIT;
