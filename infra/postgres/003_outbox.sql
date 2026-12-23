-- Lets a charge be finished, or undone, after a crash.
ALTER TABLE charges
    ADD COLUMN idem_key TEXT,
    ADD COLUMN bin      CHAR(6),
    ADD COLUMN last4    CHAR(4);

-- At most one charge per idempotency key, whatever the application does.
CREATE UNIQUE INDEX charges_idem_key ON charges (merchant_id, idem_key);
CREATE INDEX charges_unfinished ON charges (created_at) WHERE status IN ('PENDING', 'REVERSING');
CREATE INDEX idempotency_keys_unfinished ON idempotency_keys (created_at) WHERE response_status IS NULL;

-- REVERSING: recovery has claimed the charge, so it can no longer be approved.
ALTER TABLE charges DROP CONSTRAINT charges_status_check;
ALTER TABLE charges ADD CONSTRAINT charges_status_check
    CHECK (status IN ('PENDING','APPROVED','DECLINED','REVERSING','REVERSED','CAPTURED','SETTLED'));

-- Work that must happen because of a charge. Rows are written in the same
-- transaction as the charge's final status and delivered at least once.
CREATE TABLE outbox (
    id              BIGSERIAL PRIMARY KEY,
    charge_id       UUID NOT NULL REFERENCES charges(charge_id),
    kind            TEXT NOT NULL CHECK (kind IN ('APPROVED','REVERSAL')),
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at    TIMESTAMPTZ,
    UNIQUE (charge_id, kind)
);
CREATE INDEX outbox_undelivered ON outbox (next_attempt_at) WHERE delivered_at IS NULL;

-- Reconciliation looks up charges by merchant and window, and holds by charge.
CREATE INDEX charges_merchant_created ON charges (merchant_id, created_at);
CREATE INDEX ledger_transactions_charge ON ledger_transactions (charge_id);
