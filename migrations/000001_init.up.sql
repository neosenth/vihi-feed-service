-- Feed Service Database Schema
-- Handles personalized feeds, user preferences, and engagement tracking

-- Enable required extensions
-- Enable required extensions (conditional based on permission)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
        CREATE EXTENSION IF NOT EXISTS "postgis";
        CREATE EXTENSION IF NOT EXISTS "vector";
    ELSE
        -- Verify uuid-ossp
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'uuid-ossp') THEN
             RAISE EXCEPTION 'Extension "uuid-ossp" is required before running feed init schema as user %.', current_user;
        END IF;
        -- Verify postgis
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'postgis') THEN
             RAISE EXCEPTION 'Extension "postgis" is required before running feed init schema as user %.', current_user;
        END IF;
        -- Verify vector
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector') THEN
             RAISE EXCEPTION 'Extension "vector" is required before running feed init schema as user %.', current_user;
        END IF;
    END IF;
END $$;

-- ============================================================================
-- USER LOCATION TRACKING
-- ============================================================================

-- User's current/last known location for proximity-based recommendations
CREATE TABLE user_locations (
    user_id UUID PRIMARY KEY,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    location GEOGRAPHY(POINT, 4326),  -- PostGIS point for efficient geo queries
    city TEXT,
    country TEXT,
    country_code VARCHAR(2),
    place_name TEXT,
    accuracy_meters INT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Spatial index for fast proximity queries
CREATE INDEX idx_user_locations_geo ON user_locations USING GIST (location);
CREATE INDEX idx_user_locations_country ON user_locations (country_code);
CREATE INDEX idx_user_locations_updated ON user_locations (updated_at DESC);

-- ============================================================================
-- PRE-COMPUTED FEEDS
-- ============================================================================

-- Pre-computed feed entries for active users
CREATE TABLE user_feeds (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID NOT NULL,
    feed_type VARCHAR(20) NOT NULL,  -- 'fyp', 'following', 'nearby', 'trending'
    content_id TEXT NOT NULL,
    score FLOAT NOT NULL DEFAULT 0,
    position INT NOT NULL,
    reason_type VARCHAR(30),  -- Why this video was included
    reason_data JSONB,        -- Additional context (e.g., hashtag match)
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ,
    
    CONSTRAINT uk_user_feed_content UNIQUE (user_id, feed_type, content_id)
);

CREATE INDEX idx_user_feeds_user_type ON user_feeds (user_id, feed_type, position);
CREATE INDEX idx_user_feeds_expires ON user_feeds (expires_at) WHERE expires_at IS NOT NULL;

-- ============================================================================
-- SEEN CONTENT (FOR DEDUPLICATION)
-- ============================================================================

-- Track content user has already seen
CREATE TABLE seen_contents (
    user_id UUID NOT NULL,
    content_id TEXT NOT NULL,
    watch_time_ms INT DEFAULT 0,
    watch_percentage FLOAT DEFAULT 0,
    seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    PRIMARY KEY (user_id, content_id)
);

-- Partition by user for efficient queries
CREATE INDEX idx_seen_contents_user_recent ON seen_contents (user_id, seen_at DESC);

-- ============================================================================
-- HIDDEN CONTENT (NOT INTERESTED)
-- ============================================================================

-- Content user doesn't want to see
CREATE TABLE hidden_content (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID NOT NULL,
    content_type VARCHAR(20) NOT NULL,  -- 'video', 'creator', 'hashtag', 'sound', 'category'
    content_id TEXT NOT NULL,
    reason TEXT,
    hidden_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    CONSTRAINT uk_hidden_content UNIQUE (user_id, content_type, content_id)
);

CREATE INDEX idx_hidden_content_user ON hidden_content (user_id, content_type);

-- ============================================================================
-- USER CONTENT PREFERENCES
-- ============================================================================

-- User's explicit content preferences
CREATE TABLE user_preferences (
    user_id UUID NOT NULL,
    category VARCHAR(50) NOT NULL,
    preference_level INT NOT NULL DEFAULT 3,  -- 1=loved, 2=liked, 3=neutral, 4=disliked, 5=hidden
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    PRIMARY KEY (user_id, category)
);

CREATE INDEX idx_user_preferences_user ON user_preferences (user_id);

-- ============================================================================
-- TRENDING CONTENT CACHE
-- ============================================================================

-- Cached trending content (computed periodically)
CREATE TABLE trending_contents (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    content_id UUID NOT NULL,
    period VARCHAR(10) NOT NULL,  -- 'hourly', 'daily', 'weekly', 'monthly'
    region VARCHAR(10),           -- NULL for global, or country_code
    score FLOAT NOT NULL,
    rank INT NOT NULL,
    view_velocity FLOAT,          -- Views per hour
    engagement_velocity FLOAT,    -- Engagements per hour
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    CONSTRAINT uk_trending_content UNIQUE (content_id, period, region)
);

CREATE INDEX idx_trending_contents_period_region ON trending_contents (period, region, rank);
CREATE INDEX idx_trending_contents_calculated ON trending_contents (calculated_at);

-- ============================================================================
-- CONTENT ENGAGEMENT SCORES (AGGREGATED FROM IXNS)
-- ============================================================================

-- Aggregated engagement metrics for ranking
CREATE TABLE content_scores (
    content_id UUID PRIMARY KEY,
    
    -- Raw counts
    view_count BIGINT NOT NULL DEFAULT 0,
    like_count BIGINT NOT NULL DEFAULT 0,
    comment_count BIGINT NOT NULL DEFAULT 0,
    share_count BIGINT NOT NULL DEFAULT 0,
    bookmark_count BIGINT NOT NULL DEFAULT 0,
    
    -- Computed metrics
    engagement_rate FLOAT DEFAULT 0,      -- (likes + comments + shares) / views
    completion_rate FLOAT DEFAULT 0,      -- % of views that watched >90%
    avg_watch_percentage FLOAT DEFAULT 0,
    skip_rate FLOAT DEFAULT 0,            -- % of views <2s
    
    -- Velocity (for trending)
    hourly_views FLOAT DEFAULT 0,
    hourly_engagements FLOAT DEFAULT 0,
    
    -- Composite score for ranking
    quality_score FLOAT DEFAULT 0,
    
    -- Location data (denormalized from content hero media)
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    location GEOGRAPHY(POINT, 4326),
    embedding vector(512),
    
    -- Metadata
    creator_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_content_scores_quality ON content_scores (quality_score DESC);
CREATE INDEX idx_content_scores_trending ON content_scores (hourly_engagements DESC);
CREATE INDEX idx_content_scores_location ON content_scores USING GIST (location);
CREATE INDEX idx_content_scores_embedding ON content_scores USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);
CREATE INDEX idx_content_scores_creator ON content_scores (creator_id);

-- ============================================================================
-- USER ENGAGEMENT PROFILE (FOR RECOMMENDATIONS)
-- ============================================================================

-- Aggregated user preferences inferred from behavior
CREATE TABLE user_engagement_profiles (
    user_id UUID PRIMARY KEY,
    
    -- Content affinities (stored as JSONB for flexibility)
    category_affinities JSONB DEFAULT '{}',    -- {"comedy": 0.8, "sports": 0.3}
    hashtag_affinities JSONB DEFAULT '{}',     -- {"#funny": 0.9, "#cooking": 0.5}
    sound_affinities JSONB DEFAULT '{}',       -- {sound_id: affinity_score}
    creator_affinities JSONB DEFAULT '{}',     -- {creator_id: affinity_score}
    
    -- Behavioral patterns
    avg_watch_time_seconds FLOAT DEFAULT 0,
    avg_session_length_minutes FLOAT DEFAULT 0,
    avg_videos_per_session FLOAT DEFAULT 0,
    
    -- Engagement rates
    like_rate FLOAT DEFAULT 0,      -- likes / views
    comment_rate FLOAT DEFAULT 0,
    share_rate FLOAT DEFAULT 0,
    
    -- Activity summary
    total_watch_time_ms BIGINT DEFAULT 0,
    total_videos_watched BIGINT DEFAULT 0,
    total_likes BIGINT DEFAULT 0,
    total_comments BIGINT DEFAULT 0,
    total_shares BIGINT DEFAULT 0,
    
    -- Timestamps
    last_active_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_user_profiles_active ON user_engagement_profiles (last_active_at DESC);

-- ============================================================================
-- FEED IMPRESSIONS LOG (FOR ANALYTICS)
-- ============================================================================

-- Track what was shown to users (for model training and analytics)
CREATE TABLE feed_impressions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID NOT NULL,
    content_id UUID NOT NULL,
    feed_type VARCHAR(20) NOT NULL,
    position INT NOT NULL,
    reason_type VARCHAR(30),
    score FLOAT,
    
    -- Outcome (updated when known)
    was_viewed BOOLEAN,
    watch_time_ms INT,
    was_liked BOOLEAN,
    was_shared BOOLEAN,
    
    -- Session info
    session_id TEXT,
    
    shown_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partition this table by time in production
CREATE INDEX idx_feed_impressions_user ON feed_impressions (user_id, shown_at DESC);
CREATE INDEX idx_feed_impressions_content ON feed_impressions (content_id, shown_at DESC);
CREATE INDEX idx_feed_impressions_session ON feed_impressions (session_id);

-- ============================================================================
-- HELPER FUNCTIONS
-- ============================================================================

-- Function to update timestamps
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Apply update triggers
CREATE TRIGGER trigger_user_locations_updated
    BEFORE UPDATE ON user_locations
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER trigger_content_scores_updated
    BEFORE UPDATE ON content_scores
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER trigger_user_profiles_updated
    BEFORE UPDATE ON user_engagement_profiles
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Function to compute distance between two points
CREATE OR REPLACE FUNCTION distance_km(lat1 FLOAT, lon1 FLOAT, lat2 FLOAT, lon2 FLOAT)
RETURNS FLOAT AS $$
BEGIN
    RETURN ST_Distance(
        ST_SetSRID(ST_MakePoint(lon1, lat1), 4326)::GEOGRAPHY,
        ST_SetSRID(ST_MakePoint(lon2, lat2), 4326)::GEOGRAPHY
    ) / 1000.0;
END;
$$ LANGUAGE plpgsql IMMUTABLE;

-- Function to get nearby content
CREATE OR REPLACE FUNCTION get_nearby_contents(
    user_lat FLOAT,
    user_lon FLOAT,
    radius_km FLOAT,
    limit_count INT DEFAULT 50
)
RETURNS TABLE (
    content_id UUID,
    distance_km FLOAT,
    quality_score FLOAT
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        vs.content_id,
        ST_Distance(
            vs.location,
            ST_SetSRID(ST_MakePoint(user_lon, user_lat), 4326)::GEOGRAPHY
        ) / 1000.0 as distance_km,
        vs.quality_score
    FROM content_scores vs
    WHERE vs.location IS NOT NULL
      AND ST_DWithin(
          vs.location,
          ST_SetSRID(ST_MakePoint(user_lon, user_lat), 4326)::GEOGRAPHY,
          radius_km * 1000
      )
    ORDER BY distance_km ASC, quality_score DESC
    LIMIT limit_count;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE IF NOT EXISTS feed_consumed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    content_id UUID,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_feed_consumed_events_content_processed
    ON feed_consumed_events(content_id, processed_at DESC);
