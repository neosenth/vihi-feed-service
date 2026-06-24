-- The gig marketplace is removed; the nearby-gig "show only nearby gigs" /
-- per-user gig radius discovery preference no longer exists. Drop the local
-- projection table that fed the new-gig geo notification lane. The notification
-- nearby-recipient query now uses a single default radius (see
-- GetNearbyRecipientsWithinRadius).
DROP TABLE IF EXISTS user_discovery_settings_proj;
