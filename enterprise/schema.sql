SELECT pg_advisory_xact_lock(701);
CREATE TABLE IF NOT EXISTS accounts (
    name text PRIMARY KEY, opening bigint NOT NULL,
    balance bigint NOT NULL CHECK (balance >= 0)
);
INSERT INTO accounts VALUES ('A101',1000000,1000000), ('A102',500000,500000),
    ('A103',250000,250000) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS transfers (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_key text UNIQUE NOT NULL,
    sender text NOT NULL REFERENCES accounts,
    recipient text NOT NULL REFERENCES accounts,
    amount bigint NOT NULL CHECK (amount > 0),
    reversal_of bigint UNIQUE REFERENCES transfers,
    created timestamptz NOT NULL DEFAULT now(),
    CHECK (sender <> recipient)
);
CREATE TABLE IF NOT EXISTS entries (
    transfer_id bigint REFERENCES transfers,
    account text REFERENCES accounts, delta bigint NOT NULL,
    PRIMARY KEY(transfer_id, account)
);
CREATE TABLE IF NOT EXISTS outbox (
    transfer_id bigint PRIMARY KEY REFERENCES transfers,
    sent timestamptz
);
CREATE INDEX IF NOT EXISTS pending ON outbox(transfer_id) WHERE sent IS NULL;
