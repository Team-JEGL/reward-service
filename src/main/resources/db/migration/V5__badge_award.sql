CREATE TABLE badge_award (
    id UUID PRIMARY KEY,
    badge_id UUID NOT NULL,
    user_id UUID NOT NULL,
    tier TEXT,
    visibility TEXT NOT NULL CHECK (visibility IN ('PUBLIC', 'HIDDEN')),
    source_type TEXT NOT NULL CHECK (source_type IN ('CHALLENGE_COMPLETION', 'LEVEL_INCREASE', 'ADMIN_GRANT')),
    source_id UUID NOT NULL,
    award_sequence BIGINT NOT NULL CHECK (award_sequence > 0),
    granted_at TIMESTAMPTZ NOT NULL,
    UNIQUE (user_id, badge_id, award_sequence)
);
