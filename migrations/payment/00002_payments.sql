-- +goose Up
CREATE TABLE payments (
    id             uuid PRIMARY KEY,
    -- Domain-level guard on top of the inbox: an order is charged once.
    order_id       uuid        NOT NULL UNIQUE,
    amount_cents   bigint      NOT NULL CHECK (amount_cents > 0),
    currency       text        NOT NULL,
    status         text        NOT NULL CHECK (status IN ('succeeded', 'failed')),
    failure_reason text,
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE payments;
