-- Source "core banking" table that the replay script writes to and Debezium captures.
CREATE TABLE IF NOT EXISTS public.transactions (
    txn_id            BIGSERIAL PRIMARY KEY,
    txn_ref           TEXT        NOT NULL,          -- business key; duplicates (client retries) share it
    step              INTEGER     NOT NULL,          -- PaySim hour 1..744
    event_time        TIMESTAMPTZ NOT NULL,          -- simulated time the transaction happened
    type              TEXT        NOT NULL,          -- CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER
    amount            NUMERIC(18,2) NOT NULL,
    name_orig         TEXT        NOT NULL,
    old_balance_orig  NUMERIC(18,2),
    new_balance_orig  NUMERIC(18,2),
    name_dest         TEXT        NOT NULL,
    old_balance_dest  NUMERIC(18,2),
    new_balance_dest  NUMERIC(18,2),
    is_fraud          BOOLEAN     NOT NULL,          -- PaySim label (used only for evaluation)
    is_flagged_fraud  BOOLEAN     NOT NULL,          -- PaySim's own simple rule
    status            TEXT        NOT NULL DEFAULT 'COMPLETED',  -- PENDING -> COMPLETED / REVERSED
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),        -- real (processing) insert time
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Full before-images on UPDATE so CDC events carry the old row too.
ALTER TABLE public.transactions REPLICA IDENTITY FULL;

CREATE INDEX IF NOT EXISTS idx_transactions_txn_ref ON public.transactions (txn_ref);
