DROP INDEX IF EXISTS idx_content_scores_passive_geo_location;

ALTER TABLE content_scores
    DROP COLUMN IF EXISTS passive_geo_country_code,
    DROP COLUMN IF EXISTS passive_geo_country,
    DROP COLUMN IF EXISTS passive_geo_city,
    DROP COLUMN IF EXISTS passive_geo_location,
    DROP COLUMN IF EXISTS passive_geo_longitude,
    DROP COLUMN IF EXISTS passive_geo_latitude;
