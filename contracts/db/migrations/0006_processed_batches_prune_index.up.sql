CREATE INDEX IF NOT EXISTS processed_batches_consumer_processed_at_idx
    ON jammy.processed_batches (consumer, processed_at);
