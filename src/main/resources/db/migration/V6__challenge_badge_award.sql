SET LOCAL lock_timeout = '5s';

-- Previously processed completions had no stored badge snapshot.
ALTER TABLE reward_completion ADD COLUMN badge_ids uuid[];

CREATE TABLE badge_definition (
    id UUID PRIMARY KEY,
    max_award_count INTEGER DEFAULT 1 CHECK (max_award_count > 0)
);

INSERT INTO badge_definition (id)
SELECT DISTINCT badge_id FROM badge_award;
