SET LOCAL lock_timeout = '5s';

-- Runs in one Flyway transaction. The first ALTER takes ACCESS EXCLUSIVE on badge_award until commit, blocking reads
-- and writes; waiting for it is capped by lock_timeout above. Nullable columns without defaults are catalog-only
-- changes, but the CHECK constraints (not NOT VALID) scan every existing row and the unique index (not CONCURRENTLY)
-- reads the whole table. Every existing award stays active.
-- The revocation evidence ID is not stored here: it lives only in admin_audit_record (D-V41-59).
ALTER TABLE badge_award
    ADD COLUMN revocation_id UUID,
    ADD COLUMN reason_code TEXT CHECK (
        reason_code IN ('OPERATOR_REVOKED', 'POLICY_VIOLATION', 'DEFINITION_DEACTIVATED')
    ),
    ADD COLUMN revoked_at TIMESTAMPTZ,
    ADD COLUMN revocation_event_id UUID,
    ADD COLUMN causation_id UUID,
    ADD CONSTRAINT badge_award_revocation_complete CHECK (
        (revocation_id IS NULL AND reason_code IS NULL AND revoked_at IS NULL
            AND revocation_event_id IS NULL AND causation_id IS NULL)
        OR (revocation_id IS NOT NULL AND reason_code IS NOT NULL AND revoked_at IS NOT NULL
            AND revocation_event_id IS NOT NULL)
    );

CREATE UNIQUE INDEX badge_award_revocation_id_key ON badge_award (revocation_id);

-- V41-C2 administrator audit records. Codes only: no request body, free text or token is copied.
-- evidence_id is the sanction or verdict ID an administrator action requires; it is never published.
CREATE TABLE admin_audit_record (
    id UUID PRIMARY KEY,
    actor_type TEXT NOT NULL CHECK (actor_type IN ('USER', 'GROUP', 'SYSTEM')),
    actor_id UUID NOT NULL,
    action TEXT NOT NULL CHECK (action ~ '^[A-Z][A-Z0-9]*(_[A-Z0-9]+)+$' AND length(action) <= 64),
    target_namespace TEXT NOT NULL CHECK (target_namespace ~ '^[a-z][a-z0-9-]{1,39}$'),
    target_type TEXT NOT NULL CHECK (target_type ~ '^[a-z][a-z0-9-]{1,39}$'),
    target_id TEXT NOT NULL CHECK (length(target_id) BETWEEN 1 AND 128),
    reason TEXT NOT NULL CHECK (reason ~ '^[A-Z][A-Z0-9]*(_[A-Z0-9]+)+$' AND length(reason) <= 64),
    before_state TEXT CHECK (before_state ~ '^[A-Z][A-Z0-9]*(_[A-Z0-9]+)+$'),
    after_state TEXT CHECK (after_state ~ '^[A-Z][A-Z0-9]*(_[A-Z0-9]+)+$'),
    evidence_id UUID,
    request_id UUID NOT NULL,
    correlation_id UUID NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX admin_audit_record_target_idx ON admin_audit_record (target_namespace, target_type, target_id);
