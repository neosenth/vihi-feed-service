-- Rollback Feed Service Database Schema

-- Drop functions
DROP FUNCTION IF EXISTS get_nearby_contents(FLOAT, FLOAT, FLOAT, INT);
DROP FUNCTION IF EXISTS distance_km(FLOAT, FLOAT, FLOAT, FLOAT);
DROP FUNCTION IF EXISTS update_updated_at_column();
DROP EXTENSION IF EXISTS vector;

-- Drop tables in reverse order of creation
DROP TABLE IF EXISTS feed_impressions;
DROP TABLE IF EXISTS user_engagement_profiles;
DROP TABLE IF EXISTS content_scores;
DROP TABLE IF EXISTS trending_contents;
DROP TABLE IF EXISTS user_preferences;
DROP TABLE IF EXISTS hidden_content;
DROP TABLE IF EXISTS seen_contents;
DROP TABLE IF EXISTS user_feeds;
DROP TABLE IF EXISTS user_locations;

-- Note: Extensions are not dropped as they may be used by other services
