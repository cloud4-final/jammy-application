DROP INDEX jammy.instructions_idempotency_key_idx;
ALTER TABLE jammy.instructions
    DROP COLUMN idempotency_key,
    DROP COLUMN idempotency_key_id;
