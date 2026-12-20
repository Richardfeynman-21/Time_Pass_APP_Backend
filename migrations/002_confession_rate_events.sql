-- Tracks per-user confession submissions in a rolling 24-hour window so deleting
-- a confession cannot bypass the daily limit. Rows older than 24 hours are pruned
-- by the background cleanup worker.
CREATE TABLE confession_rate_events (
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Supports index-only scan per user for the rolling 24h limit check.
CREATE INDEX idx_confession_rate_events_user_created
    ON confession_rate_events (user_id, created_at DESC);

-- Supports fast cleanup of expired rows older than 24 hours.
CREATE INDEX idx_confession_rate_events_created
    ON confession_rate_events (created_at);

-- Backfill recent submissions so existing users keep their current 24h count on rollout.
INSERT INTO confession_rate_events (user_id, created_at)
SELECT author_id, created_at
FROM confessions
WHERE created_at > NOW() - INTERVAL '24 hours';
