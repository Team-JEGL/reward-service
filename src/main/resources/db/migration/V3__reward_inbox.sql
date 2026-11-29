CREATE TABLE reward_inbox (
    event_id uuid PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);
