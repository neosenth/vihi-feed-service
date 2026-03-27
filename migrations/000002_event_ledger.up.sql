CREATE TABLE IF NOT EXISTS feed_consumed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    content_id UUID,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_feed_consumed_events_content_processed
    ON feed_consumed_events(content_id, processed_at DESC);
