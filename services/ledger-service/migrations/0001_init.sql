CREATE TABLE accounts (
    id            TEXT PRIMARY KEY,
    owner         TEXT   NOT NULL,
    currency      TEXT   NOT NULL,
    balance_minor BIGINT NOT NULL CHECK (balance_minor >= 0)
);

-- One row per payment the ledger has decided. The primary key is what makes
-- settlement idempotent: a redelivered event can't settle twice.
CREATE TABLE payments (
    payment_id         UUID PRIMARY KEY,
    from_account       TEXT        NOT NULL,
    to_account         TEXT        NOT NULL,
    amount_minor       BIGINT      NOT NULL,
    currency           TEXT        NOT NULL,
    status             TEXT        NOT NULL CHECK (status IN ('settled', 'declined')),
    reason             TEXT,
    from_balance_minor BIGINT,
    decided_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Double-entry: every settled payment writes a debit (negative) and a credit
-- (positive) that sum to zero.
CREATE TABLE ledger_entries (
    id           BIGSERIAL PRIMARY KEY,
    payment_id   UUID        NOT NULL REFERENCES payments (payment_id),
    account_id   TEXT        NOT NULL REFERENCES accounts (id),
    amount_minor BIGINT      NOT NULL CHECK (amount_minor <> 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ledger_entries_account_idx ON ledger_entries (account_id, id DESC);

-- Demo accounts.
INSERT INTO accounts (id, owner, currency, balance_minor) VALUES
    ('acc_alice', 'Alice', 'USD',   5000000),
    ('acc_bob',   'Bob',   'USD',    150000),
    ('acc_carol', 'Carol', 'USD',  25000000),
    ('acc_dave',  'Dave',  'EUR',    300000);
