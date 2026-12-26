ALTER TABLE jammy.processed_batches
    DROP CONSTRAINT processed_batches_source_evidence_check,
    DROP COLUMN source_events_sha256,
    DROP COLUMN source_event_count;
