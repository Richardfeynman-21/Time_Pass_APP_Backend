-- Stores one alumni wishlist opt-in per user account (idempotent inserts).
CREATE TABLE alumni_wishlist (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
