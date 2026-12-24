SET LOCAL lock_timeout = '5s';

-- code: a per-table unique definition code that operations supply when they register a definition (D-V41-108).
-- It is never part of a public response and never changes once set.
-- Existing rows and badge definitions registered implicitly by a first grant have no code yet, so the column stays
-- nullable; operations fill it when registering the catalog, and a later migration can add NOT NULL once every row
-- has one. PostgreSQL UNIQUE allows any number of NULLs. No migration seeds catalog codes.
ALTER TABLE badge_definition
    ADD COLUMN code TEXT CONSTRAINT badge_definition_code_format CHECK (code ~ '^[A-Z][A-Z0-9]{1,15}$'),
    ADD CONSTRAINT badge_definition_code_key UNIQUE (code);

ALTER TABLE title_definition
    ADD COLUMN code TEXT CONSTRAINT title_definition_code_format CHECK (code ~ '^[A-Z][A-Z0-9]{1,15}$'),
    ADD CONSTRAINT title_definition_code_key UNIQUE (code);

-- A code may be filled once but never changed or cleared afterwards.
CREATE FUNCTION reject_definition_code_change() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    RAISE EXCEPTION 'definition code cannot change once set' USING ERRCODE = 'check_violation';
END;
$$;

CREATE TRIGGER badge_definition_code_immutable
    BEFORE UPDATE OF code ON badge_definition
    FOR EACH ROW
    WHEN (OLD.code IS NOT NULL AND NEW.code IS DISTINCT FROM OLD.code)
    EXECUTE FUNCTION reject_definition_code_change();

CREATE TRIGGER title_definition_code_immutable
    BEFORE UPDATE OF code ON title_definition
    FOR EACH ROW
    WHEN (OLD.code IS NOT NULL AND NEW.code IS DISTINCT FROM OLD.code)
    EXECUTE FUNCTION reject_definition_code_change();
