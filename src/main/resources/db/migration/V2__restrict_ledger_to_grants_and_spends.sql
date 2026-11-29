ALTER TABLE reward_ledger_entry
    ADD CONSTRAINT reward_ledger_positive_amount CHECK (amount > 0),
    ADD CONSTRAINT reward_ledger_supported_change CHECK (
        (asset = 'EXPERIENCE' AND change = 'XP_GRANT')
        OR (asset = 'POINT' AND change IN ('POINT_CREDIT', 'POINT_DEBIT'))
    );
