ALTER TABLE jammy.processed_batches
    ADD COLUMN source_event_count integer,
    ADD COLUMN source_events_sha256 text,
    ADD CONSTRAINT processed_batches_source_evidence_check CHECK (
        (source_event_count IS NULL AND source_events_sha256 IS NULL)
        OR (source_event_count IS NOT NULL AND source_event_count > 0
            AND source_events_sha256 IS NOT NULL AND source_events_sha256 ~ '^[a-f0-9]{64}$')
    ) NOT VALID;
