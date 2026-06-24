-- Recreate the gig discovery-settings projection (mirrors 000003).
CREATE TABLE IF NOT EXISTS user_discovery_settings_proj (
    user_id               UUID PRIMARY KEY,
    gig_radius_km         INTEGER NOT NULL DEFAULT 15,
    show_only_nearby_gigs BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
