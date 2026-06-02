ALTER TABLE content_scores
    ADD COLUMN passive_geo_latitude DOUBLE PRECISION,
    ADD COLUMN passive_geo_longitude DOUBLE PRECISION,
    ADD COLUMN passive_geo_location GEOGRAPHY(POINT, 4326),
    ADD COLUMN passive_geo_city TEXT,
    ADD COLUMN passive_geo_country TEXT,
    ADD COLUMN passive_geo_country_code TEXT;

CREATE INDEX idx_content_scores_passive_geo_location
    ON content_scores USING GIST (passive_geo_location);
