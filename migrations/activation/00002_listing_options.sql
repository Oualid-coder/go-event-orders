-- +goose Up
CREATE TABLE listing_options (
    id           uuid PRIMARY KEY,
    -- Domain-level guard on top of the inbox: an order activates one option.
    order_id     uuid        NOT NULL UNIQUE,
    listing_id   uuid        NOT NULL,
    option_type  text        NOT NULL CHECK (option_type IN ('boost', 'urgent')),
    activated_at timestamptz NOT NULL,
    expires_at   timestamptz NOT NULL
);

-- "Which options are active on this listing right now?"
CREATE INDEX listing_options_active_idx ON listing_options (listing_id, expires_at);

-- +goose Down
DROP TABLE listing_options;
