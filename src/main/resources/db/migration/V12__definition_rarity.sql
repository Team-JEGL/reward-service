SET LOCAL lock_timeout = '5s';

-- rarity: 5-tier rarity for both badge and title definitions (D-V41-76, Duet-D06).
-- COMMON(일반), UNCOMMON(고급), RARE(희귀), EPIC(영웅), LEGENDARY(전설).
-- Non-volatile default fills existing rows and implicit first-grant registrations as COMMON;
-- the CHECK constraint scans the (small) definition tables. No migration seeds catalog data.
ALTER TABLE badge_definition
    ADD COLUMN rarity TEXT NOT NULL DEFAULT 'COMMON'
        CONSTRAINT badge_definition_rarity_check
            CHECK (rarity IN ('COMMON', 'UNCOMMON', 'RARE', 'EPIC', 'LEGENDARY'));

ALTER TABLE title_definition
    ADD COLUMN rarity TEXT NOT NULL DEFAULT 'COMMON'
        CONSTRAINT title_definition_rarity_check
            CHECK (rarity IN ('COMMON', 'UNCOMMON', 'RARE', 'EPIC', 'LEGENDARY'));
