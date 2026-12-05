ALTER TABLE jammy.instructions
    ADD COLUMN idempotency_key_id text,
    ADD COLUMN idempotency_key text,
    ADD CONSTRAINT instructions_idempotency_pair_check
        CHECK ((idempotency_key_id IS NULL) = (idempotency_key IS NULL));

CREATE UNIQUE INDEX instructions_idempotency_key_idx
    ON jammy.instructions (idempotency_key_id, idempotency_key);
