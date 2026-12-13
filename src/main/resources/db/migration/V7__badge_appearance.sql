SET LOCAL lock_timeout = '5s';

ALTER TABLE badge_definition
    ADD COLUMN appearance_version INTEGER NOT NULL DEFAULT 1 CHECK (appearance_version > 0),
    ADD COLUMN theme_key TEXT NOT NULL DEFAULT 'default' CHECK (theme_key ~ '^[a-z][a-z0-9_-]*$'),
    ADD COLUMN icon_asset_ref JSONB CHECK (
        jsonb_typeof(icon_asset_ref) = 'object'
        AND icon_asset_ref ?& ARRAY['namespace', 'type', 'id']
        AND icon_asset_ref - ARRAY['namespace', 'type', 'id'] = '{}'::jsonb
        AND jsonb_typeof(icon_asset_ref -> 'namespace') = 'string'
        AND icon_asset_ref ->> 'namespace' ~ '^[a-z][a-z0-9-]{1,39}$'
        AND jsonb_typeof(icon_asset_ref -> 'type') = 'string'
        AND icon_asset_ref ->> 'type' ~ '^[a-z][a-z0-9-]{1,39}$'
        AND jsonb_typeof(icon_asset_ref -> 'id') = 'string'
        AND char_length(icon_asset_ref ->> 'id') BETWEEN 1 AND 128
    ),
    ADD COLUMN glow_style_key TEXT CHECK (glow_style_key ~ '^[a-z][a-z0-9_-]*$'),
    ADD COLUMN ornament_key TEXT CHECK (ornament_key ~ '^[a-z][a-z0-9_-]*$'),
    ADD COLUMN hero_art_key TEXT CHECK (hero_art_key ~ '^[a-z][a-z0-9_-]*$'),
    ADD COLUMN border_style_key TEXT CHECK (border_style_key ~ '^[a-z][a-z0-9_-]*$'),
    ADD COLUMN typography_key TEXT CHECK (typography_key ~ '^[a-z][a-z0-9_-]*$'),
    ADD COLUMN names JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
        jsonb_typeof(names) = 'object'
        AND NOT jsonb_path_exists(names, '$.keyvalue() ? (@.value.type() != "string")')
    ),
    ADD COLUMN status TEXT NOT NULL DEFAULT 'INACTIVE' CHECK (status IN ('ACTIVE', 'INACTIVE'));

CREATE INDEX badge_definition_public_page_idx ON badge_definition (id) WHERE status = 'ACTIVE';
CREATE INDEX badge_award_owner_page_idx ON badge_award (user_id, id);
