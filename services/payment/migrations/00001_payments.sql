-- +goose Up
CREATE TABLE payments (
    id                 text        PRIMARY KEY,
    order_id           text        NOT NULL,
    provider_reference text        NOT NULL DEFAULT '',
    idempotency_key    text        NOT NULL UNIQUE,
    amount_minor       bigint      NOT NULL CHECK (amount_minor > 0),
    currency           text        NOT NULL,
    status             text        NOT NULL,
    attempt_count      integer     NOT NULL DEFAULT 0,
    last_polled_at     timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT payments_status_valid
        CHECK (status IN ('processing', 'succeeded', 'failed', 'unknown',
                          'reconciling', 'manual_review'))
);

CREATE INDEX payments_reconcilable
    ON payments (last_polled_at NULLS FIRST)
    WHERE status IN ('unknown', 'reconciling');

-- +goose Down
DROP INDEX payments_reconcilable;
DROP TABLE payments;
