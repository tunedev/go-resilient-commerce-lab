-- +goose Up
CREATE TABLE order_sagas (
    id                 text        PRIMARY KEY,
    order_id           text        NOT NULL UNIQUE REFERENCES orders (id),
    current_step       text        NOT NULL,
    status             text        NOT NULL,
    compensation_cause text,
    last_error         text        NOT NULL DEFAULT '',
    retry_count        integer     NOT NULL DEFAULT 0,
    version            bigint      NOT NULL DEFAULT 0,
    next_attempt_at    timestamptz NOT NULL DEFAULT now(),
    step_started_at    timestamptz NOT NULL DEFAULT now(),
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT order_sagas_status_valid
        CHECK (status IN ('running', 'completed', 'compensated', 'manual_review')),
    CONSTRAINT order_sagas_step_valid
        CHECK (current_step IN ('reserve_inventory', 'start_payment', 'await_payment',
                                'confirm_order', 'release_inventory')),
    CONSTRAINT order_sagas_cause_valid
        CHECK (compensation_cause IN ('reservation_failed', 'payment_declined')),
    CONSTRAINT order_sagas_cause_iff_compensating
        CHECK ((compensation_cause IS NOT NULL) = (current_step = 'release_inventory'))
);

CREATE INDEX order_sagas_due ON order_sagas (next_attempt_at) WHERE status = 'running';

CREATE TABLE order_saga_reservations (
    saga_id        text NOT NULL REFERENCES order_sagas (id),
    sku            text NOT NULL,
    reservation_id text NOT NULL,
    PRIMARY KEY (saga_id, sku)
);

-- Legal order status transitions; the trigger below refuses any other change.
CREATE TABLE order_status_edges (
    from_status text NOT NULL,
    to_status   text NOT NULL,
    PRIMARY KEY (from_status, to_status)
);

INSERT INTO order_status_edges (from_status, to_status) VALUES
    ('pending', 'inventory_reserved'),
    ('pending', 'cancelled'),
    ('pending', 'expired'),
    ('pending', 'manual_review'),
    ('inventory_reserved', 'payment_pending'),
    ('inventory_reserved', 'cancelled'),
    ('inventory_reserved', 'manual_review'),
    ('payment_pending', 'payment_succeeded'),
    ('payment_pending', 'payment_failed'),
    ('payment_pending', 'awaiting_reconciliation'),
    ('payment_pending', 'manual_review'),
    ('payment_succeeded', 'confirmed'),
    ('payment_succeeded', 'manual_review'),
    ('payment_failed', 'cancelled'),
    ('awaiting_reconciliation', 'payment_succeeded'),
    ('awaiting_reconciliation', 'payment_failed'),
    ('awaiting_reconciliation', 'manual_review');

-- +goose StatementBegin
CREATE FUNCTION orders_guard_status_transition() RETURNS trigger AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status AND NOT EXISTS (
        SELECT 1 FROM order_status_edges
        WHERE from_status = OLD.status AND to_status = NEW.status
    ) THEN
        RAISE EXCEPTION 'illegal order status transition % -> %', OLD.status, NEW.status
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER orders_status_transition
    BEFORE UPDATE OF status ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_guard_status_transition();

-- +goose Down
DROP TRIGGER orders_status_transition ON orders;
DROP FUNCTION orders_guard_status_transition();
DROP TABLE order_status_edges;
DROP TABLE order_saga_reservations;
DROP TABLE order_sagas;
