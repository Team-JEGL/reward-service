-- Previously processed completions had no stored badge snapshot.
ALTER TABLE reward_completion ADD COLUMN badge_ids uuid[];

CREATE UNIQUE INDEX badge_award_challenge_user_badge_uidx
    ON badge_award (user_id, badge_id)
    WHERE source_type = 'CHALLENGE_COMPLETION';
