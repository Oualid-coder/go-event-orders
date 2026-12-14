-- +goose Up
CREATE TABLE orders (
    id             uuid PRIMARY KEY,
    listing_id     uuid        NOT NULL,
    user_id        uuid        NOT NULL,
    option_type    text        NOT NULL CHECK (option_type IN ('boost', 'urgent')),
    amount_cents   bigint      NOT NULL CHECK (amount_cents > 0),
    currency       text        NOT NULL,
    status         text        NOT NULL CHECK (status IN ('pending', 'paid', 'activated', 'failed')),
    failure_reason text,
    created_at     timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL
);

-- One row per Idempotency-Key. The stored response is returned verbatim when
-- the key is presented again. The key is inserted before the order, hence the
-- deferred foreign key.
CREATE TABLE idempotency_keys (
    key             text PRIMARY KEY,
    request_hash    text        NOT NULL,
    order_id        uuid        NOT NULL REFERENCES orders (id) DEFERRABLE INITIALLY DEFERRED,
    response_status integer     NOT NULL,
    response_body   text        NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE idempotency_keys;
DROP TABLE orders;
