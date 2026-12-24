SET LOCAL lock_timeout = '5s';

-- condition_visibility: whether a definition's existence may be shown before it is earned.
-- It is a property of the definition and unrelated to badge_award.visibility (the holder's display setting).
-- launch_flag: a definition is listed publicly only after launch. Existing rows keep their current public behavior.
-- Non-volatile defaults are catalog-only changes; the CHECK constraint scans the (small) definition tables.
ALTER TABLE badge_definition
    ADD COLUMN condition_visibility TEXT NOT NULL DEFAULT 'PUBLIC'
        CHECK (condition_visibility IN ('PUBLIC', 'HIDDEN')),
    ADD COLUMN launch_flag BOOLEAN NOT NULL DEFAULT TRUE;

ALTER TABLE title_definition
    ADD COLUMN condition_visibility TEXT NOT NULL DEFAULT 'PUBLIC'
        CHECK (condition_visibility IN ('PUBLIC', 'HIDDEN')),
    ADD COLUMN launch_flag BOOLEAN NOT NULL DEFAULT TRUE;

-- No migration seeds catalog definitions, so there are no rows to mark HIDDEN or unlaunched here.

-- The public catalogs page only definitions that are ACTIVE, PUBLIC and launched.
CREATE INDEX badge_definition_listed_page_idx ON badge_definition (id)
    WHERE status = 'ACTIVE' AND condition_visibility = 'PUBLIC' AND launch_flag;
DROP INDEX badge_definition_public_page_idx;

CREATE INDEX title_definition_listed_page_idx ON title_definition (id)
    WHERE status = 'ACTIVE' AND condition_visibility = 'PUBLIC' AND launch_flag;
DROP INDEX title_definition_public_page_idx;
