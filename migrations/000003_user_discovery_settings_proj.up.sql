-- Local projection of user discovery settings (gig radius) into the feed DB so
-- the new-gig "nearby" notification lane can join it against user_locations in a
-- single spatial query. Populated from vihi.user.events.v1
-- user.discovery_settings.updated events. Users without a row fall back to the
-- default gig radius at query time (see GetNearbyRecipientsWithinRadius).
CREATE TABLE IF NOT EXISTS user_discovery_settings_proj (
    user_id               UUID PRIMARY KEY,
    gig_radius_km         INTEGER NOT NULL DEFAULT 15,
    show_only_nearby_gigs BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
