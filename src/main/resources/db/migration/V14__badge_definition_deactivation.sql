SET LOCAL lock_timeout = '5s';

-- deactivated_at marks a definition whose awards are revoked in bulk and which can never be granted while it is set.
-- status alone cannot express this: a badge grant ignores status, and a definition registered by its first grant is
-- INACTIVE by default. Existing definitions stay grantable (NULL).
-- Runs in one Flyway transaction. The CHECK scans the (small) definition table, but the ALTER's ACCESS EXCLUSIVE lock
-- lasts until the index below is built, so reads of badge_definition (catalog, owned list, eligibility) wait too.
ALTER TABLE badge_definition
    ADD COLUMN deactivated_at TIMESTAMPTZ,
    ADD CONSTRAINT badge_definition_deactivated_inactive CHECK (deactivated_at IS NULL OR status = 'INACTIVE');

-- Deactivation revokes active awards of one badge in batches. Not CONCURRENTLY: the build reads the whole badge_award
-- table and blocks its writes until commit.
CREATE INDEX badge_award_active_badge_idx ON badge_award (badge_id, id) WHERE revoked_at IS NULL;
