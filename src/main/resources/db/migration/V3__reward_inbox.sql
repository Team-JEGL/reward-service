CREATE TABLE reward_inbox (
    event_id uuid PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE reward_completion (
    completion_id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    experience bigint NOT NULL CHECK (experience >= 0),
    points bigint NOT NULL CHECK (points >= 0)
);
