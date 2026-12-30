SET LOCAL lock_timeout = '5s';

-- exposure_version orders the published exposure state of one definition (D-V41-132). Every new value comes from one
-- sequence, so a definition that is deleted and registered again never goes back to an earlier version.
-- Existing rows start at 1 with the migration time. Both columns have defaults because an application version that does
-- not know them keeps inserting definitions during a rolling deployment.
CREATE SEQUENCE definition_exposure_version_seq START WITH 2;

ALTER TABLE badge_definition
    ADD COLUMN exposure_version BIGINT NOT NULL DEFAULT 1
        CONSTRAINT badge_definition_exposure_version_check CHECK (exposure_version >= 1),
    ADD COLUMN exposure_changed_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE badge_definition
    ALTER COLUMN exposure_version SET DEFAULT nextval('definition_exposure_version_seq');

ALTER TABLE title_definition
    ADD COLUMN exposure_version BIGINT NOT NULL DEFAULT 1
        CONSTRAINT title_definition_exposure_version_check CHECK (exposure_version >= 1),
    ADD COLUMN exposure_changed_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE title_definition
    ALTER COLUMN exposure_version SET DEFAULT nextval('definition_exposure_version_seq');

-- The database raises the version, so operational SQL and older application versions cannot change the state without it.
-- The column list must cover every input of the exposure rule (EXPOSED in ListedDefinitions.kt).
-- An explicit raise (SET exposure_version = DEFAULT) is allowed for a change of the rule itself; lowering is rejected.
CREATE FUNCTION raise_definition_exposure_version() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    IF NEW.exposure_version < OLD.exposure_version THEN
        RAISE EXCEPTION 'definition exposure version cannot decrease' USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.exposure_version = OLD.exposure_version
        AND (NEW.status, NEW.condition_visibility, NEW.launch_flag, NEW.code)
            IS DISTINCT FROM (OLD.status, OLD.condition_visibility, OLD.launch_flag, OLD.code) THEN
        NEW.exposure_version := GREATEST(
            nextval(format('%I.definition_exposure_version_seq', TG_TABLE_SCHEMA)), OLD.exposure_version + 1);
    END IF;
    IF NEW.exposure_version > OLD.exposure_version THEN
        NEW.exposure_changed_at := clock_timestamp();
    ELSE
        NEW.exposure_changed_at := OLD.exposure_changed_at;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER badge_definition_exposure_version
    BEFORE UPDATE ON badge_definition
    FOR EACH ROW EXECUTE FUNCTION raise_definition_exposure_version();

CREATE TRIGGER title_definition_exposure_version
    BEFORE UPDATE ON title_definition
    FOR EACH ROW EXECUTE FUNCTION raise_definition_exposure_version();

-- The relay publishes each lane on its own, so a blocked definition state event never holds back other events.
-- A constant default is a catalog-only change.
ALTER TABLE outbox_event ADD COLUMN lane TEXT NOT NULL DEFAULT 'DEFAULT';

-- Progress of a one-off republication, keyed by the operator's run ID.
CREATE TABLE definition_exposure_republish (
    kind TEXT NOT NULL CHECK (kind IN ('BADGE', 'TITLE')),
    run_id UUID NOT NULL,
    last_definition_id UUID,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (kind, run_id)
);
