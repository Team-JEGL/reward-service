CREATE TABLE reward_account (
    user_id uuid NOT NULL,
    asset varchar(16) NOT NULL CHECK (asset IN ('EXPERIENCE', 'POINT')),
    balance bigint NOT NULL CHECK (balance >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, asset)
);

CREATE TABLE reward_ledger_entry (
    id uuid PRIMARY KEY,
    entry_number bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    user_id uuid NOT NULL,
    asset varchar(16) NOT NULL,
    actor varchar(255) NOT NULL,
    request_key uuid NOT NULL,
    change varchar(32) NOT NULL,
    amount bigint NOT NULL CHECK (amount <> 0),
    balance_after bigint NOT NULL CHECK (balance_after >= 0),
    source_type varchar(64) NOT NULL,
    source_id uuid NOT NULL,
    created_at timestamptz NOT NULL,
    FOREIGN KEY (user_id, asset) REFERENCES reward_account (user_id, asset),
    UNIQUE (actor, request_key),
    CHECK (
        (asset = 'EXPERIENCE' AND ((change = 'XP_GRANT' AND amount > 0) OR change = 'XP_ADJUSTMENT'))
        OR
        (asset = 'POINT' AND ((change IN ('POINT_CREDIT', 'POINT_DEBIT') AND amount > 0)
                             OR change = 'POINT_ADJUSTMENT'))
    )
);

CREATE INDEX reward_ledger_account_page ON reward_ledger_entry (user_id, asset, entry_number DESC);
