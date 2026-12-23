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

-- One committed audit record per posting. Preserve history on existing lab volumes.
CREATE TABLE IF NOT EXISTS posting_audit (
    transfer_id bigint PRIMARY KEY REFERENCES transfers,
    action text NOT NULL CHECK (action IN ('posted','reversed')),
    original_id bigint REFERENCES transfers,
    amount bigint NOT NULL,
    source_mask text NOT NULL,
    destination_mask text NOT NULL,
    recorded_at timestamptz NOT NULL
);
INSERT INTO posting_audit
SELECT id, CASE WHEN reversal_of IS NULL THEN 'posted' ELSE 'reversed' END,
       reversal_of, amount, '**' || right(sender,2), '**' || right(recipient,2), created
FROM transfers ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION protect_posting_audit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Posting audit is append-only';
END;
$$;
CREATE OR REPLACE TRIGGER audit_immutable
BEFORE UPDATE OR DELETE OR TRUNCATE ON posting_audit
FOR EACH STATEMENT EXECUTE FUNCTION protect_posting_audit();

-- One reporting row per business event, even after a crash before offset commit.
CREATE TABLE IF NOT EXISTS posting_projection (
    transfer_id bigint PRIMARY KEY,
    amount bigint NOT NULL CHECK (amount > 0),
    reversal_of bigint,
    deliveries bigint NOT NULL DEFAULT 1
);
