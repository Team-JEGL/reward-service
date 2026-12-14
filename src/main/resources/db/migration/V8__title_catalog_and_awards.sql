CREATE TABLE title_definition (
    id UUID PRIMARY KEY,
    names JSONB NOT NULL CHECK (
        jsonb_typeof(names) = 'object'
        AND names <> '{}'::jsonb
        AND NOT jsonb_path_exists(names, '$.keyvalue() ? (@.value.type() != "string")')
    ),
    text_style_key TEXT NOT NULL CHECK (
        text_style_key ~ '^[a-z][a-z0-9_-]*$'
        AND text_style_key !~ '^([a-f0-9]{3}|[a-f0-9]{4}|[a-f0-9]{6}|[a-f0-9]{8})$'
    ),
    theme_key TEXT CHECK (theme_key IS NULL),
    ornament_key TEXT CHECK (ornament_key IS NULL),
    appearance_version INTEGER NOT NULL DEFAULT 1 CHECK (appearance_version > 0),
    status TEXT NOT NULL DEFAULT 'INACTIVE' CHECK (status IN ('ACTIVE', 'INACTIVE'))
);

-- A user can receive each title once. Requests carry a globally unique retry key.
CREATE TABLE title_award (
    id UUID PRIMARY KEY,
    title_id UUID NOT NULL REFERENCES title_definition (id),
    user_id UUID NOT NULL,
    idempotency_key UUID NOT NULL UNIQUE,
    granted_at TIMESTAMPTZ NOT NULL,
    UNIQUE (user_id, title_id)
);

CREATE INDEX title_definition_public_page_idx ON title_definition (id) WHERE status = 'ACTIVE';
CREATE INDEX title_award_owner_page_idx ON title_award (user_id, id);
