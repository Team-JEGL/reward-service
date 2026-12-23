SET LOCAL lock_timeout = '5s';

-- Nullable columns without defaults are catalog-only changes. Every existing award stays active.
ALTER TABLE title_award
    ADD COLUMN revocation_id UUID,
    ADD COLUMN reason_code TEXT CHECK (
        reason_code IN ('OPERATOR_REVOKED', 'POLICY_VIOLATION', 'DEFINITION_DEACTIVATED')
    ),
    ADD COLUMN revoked_at TIMESTAMPTZ,
    ADD COLUMN revocation_event_id UUID,
    ADD COLUMN causation_id UUID,
    ADD CONSTRAINT title_award_revocation_complete CHECK (
        (revocation_id IS NULL AND reason_code IS NULL AND revoked_at IS NULL
            AND revocation_event_id IS NULL AND causation_id IS NULL)
        OR (revocation_id IS NOT NULL AND reason_code IS NOT NULL AND revoked_at IS NOT NULL
            AND revocation_event_id IS NOT NULL)
    );

CREATE UNIQUE INDEX title_award_revocation_id_key ON title_award (revocation_id);

-- A user holds at most one active award per title. A revoked title can be granted again under a new award.
-- The old constraint guarantees that existing rows satisfy the new index; build it before dropping the old one.
CREATE UNIQUE INDEX title_award_active_owner_key ON title_award (user_id, title_id) WHERE revoked_at IS NULL;
ALTER TABLE title_award DROP CONSTRAINT title_award_user_id_title_id_key;

-- Deactivation revokes active awards of one title in batches.
CREATE INDEX title_award_active_title_idx ON title_award (title_id, id) WHERE revoked_at IS NULL;
