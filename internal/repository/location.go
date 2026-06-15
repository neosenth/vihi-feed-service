package repository

import (
	"context"
	"database/sql"
	"errors"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// LocationRepository handles user location data
type LocationRepository struct {
	db *sqlx.DB
}

// NewLocationRepository creates a new location repository
func NewLocationRepository(db *sqlx.DB) *LocationRepository {
	return &LocationRepository{db: db}
}

// GetUserLocation retrieves user's current location
func (r *LocationRepository) GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.UserLocation, error) {
	var loc models.UserLocation
	query := `
		SELECT user_id, latitude, longitude, city, country, country_code, 
		       place_name, accuracy_meters, updated_at, created_at
		FROM user_locations
		WHERE user_id = $1
	`
	err := r.db.GetContext(ctx, &loc, query, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &loc, nil
}

// UpsertUserLocation updates or inserts user's location
func (r *LocationRepository) UpsertUserLocation(ctx context.Context, loc *models.UserLocation) error {
	query := `
		INSERT INTO user_locations (
			user_id, latitude, longitude, location, city, country, 
			country_code, place_name, accuracy_meters, updated_at
		) VALUES (
			$1, $2, $3, ST_SetSRID(ST_MakePoint($3, $2), 4326)::GEOGRAPHY,
			$4, $5, $6, $7, $8, NOW()
		)
		ON CONFLICT (user_id) DO UPDATE SET
			latitude = EXCLUDED.latitude,
			longitude = EXCLUDED.longitude,
			location = EXCLUDED.location,
			city = EXCLUDED.city,
			country = EXCLUDED.country,
			country_code = EXCLUDED.country_code,
			place_name = EXCLUDED.place_name,
			accuracy_meters = EXCLUDED.accuracy_meters,
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query,
		loc.UserID, loc.Latitude, loc.Longitude,
		loc.City, loc.Country, loc.CountryCode, loc.PlaceName, loc.AccuracyMeter,
	)
	return err
}

// NearbyRecipient is a user near a point, with their distance from it.
type NearbyRecipient struct {
	UserID     uuid.UUID `db:"user_id"`
	DistanceKm float64   `db:"distance_km"`
}

// GetNearbyRecipientsWithinRadius returns users whose last-known location is
// within their OWN gig radius preference (default defaultRadiusKm, capped at
// maxRadiusKm) of the given point, ordered nearest-first. This powers the
// aggressive new-gig geo notification lane: a user is a candidate when the gig
// falls inside the radius they care about.
func (r *LocationRepository) GetNearbyRecipientsWithinRadius(ctx context.Context, lat, lng, maxRadiusKm float64, defaultRadiusKm, limit int) ([]NearbyRecipient, error) {
	query := `
		SELECT ul.user_id,
		       ST_Distance(
			       ul.location,
			       ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY
		       ) / 1000.0 AS distance_km
		FROM user_locations ul
		LEFT JOIN user_discovery_settings_proj ds ON ds.user_id = ul.user_id
		WHERE ST_DWithin(
			ul.location,
			ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY,
			LEAST(COALESCE(ds.gig_radius_km, $4), $3) * 1000
		)
		ORDER BY distance_km
		LIMIT $5
	`
	var recipients []NearbyRecipient
	err := r.db.SelectContext(ctx, &recipients, query, lat, lng, maxRadiusKm, defaultRadiusKm, limit)
	return recipients, err
}

// GetNearbyUsers returns users near a location (for collaborative filtering)
func (r *LocationRepository) GetNearbyUsers(ctx context.Context, lat, lng float64, radiusKm float64, limit int) ([]uuid.UUID, error) {
	query := `
		SELECT user_id
		FROM user_locations
		WHERE ST_DWithin(
			location,
			ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY,
			$3 * 1000
		)
		ORDER BY ST_Distance(
			location,
			ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY
		)
		LIMIT $4
	`
	var userIDs []uuid.UUID
	err := r.db.SelectContext(ctx, &userIDs, query, lat, lng, radiusKm, limit)
	return userIDs, err
}
