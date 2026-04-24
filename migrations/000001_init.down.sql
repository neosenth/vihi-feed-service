-- Rollback Feed Service Database Schema

-- Drop triggers before their backing functions.
DROP TRIGGER IF EXISTS trigger_user_locations_updated ON user_locations;
DROP TRIGGER IF EXISTS trigger_content_scores_updated ON content_scores;
DROP TRIGGER IF EXISTS trigger_user_profiles_updated ON user_engagement_profiles;

-- Drop tables in reverse order of creation
DROP TABLE IF EXISTS feed_consumed_events;
DROP TABLE IF EXISTS feed_impressions;
DROP TABLE IF EXISTS user_engagement_profiles;
DROP TABLE IF EXISTS content_scores;
DROP TABLE IF EXISTS trending_contents;
DROP TABLE IF EXISTS user_preferences;
DROP TABLE IF EXISTS hidden_content;
DROP TABLE IF EXISTS seen_contents;
DROP TABLE IF EXISTS user_feeds;
DROP TABLE IF EXISTS user_locations;

-- Drop functions after dependent triggers/tables are gone.
DROP FUNCTION IF EXISTS get_nearby_contents(FLOAT, FLOAT, FLOAT, INT);
DROP FUNCTION IF EXISTS distance_km(FLOAT, FLOAT, FLOAT, FLOAT);
DROP FUNCTION IF EXISTS update_updated_at_column();

-- Note: Extensions are not dropped as they may be used by other services
