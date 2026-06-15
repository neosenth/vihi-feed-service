package repository

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// DiscoverySettingsProjRepository maintains a local projection of user gig-radius
// discovery settings (sourced from user-service events) so the new-gig nearby
// notification lane can join it against user_locations in one spatial query.
type DiscoverySettingsProjRepository struct {
	db *sqlx.DB
}

// NewDiscoverySettingsProjRepository creates a new projection repository.
func NewDiscoverySettingsProjRepository(db *sqlx.DB) *DiscoverySettingsProjRepository {
	return &DiscoverySettingsProjRepository{db: db}
}

// Upsert records the latest gig-radius discovery settings for a user. Older
// events never overwrite newer state (guarded on updated_at).
func (r *DiscoverySettingsProjRepository) Upsert(ctx context.Context, userID uuid.UUID, gigRadiusKm int32, showOnlyNearbyGigs bool, updatedAt time.Time) error {
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	query := `
		INSERT INTO user_discovery_settings_proj (user_id, gig_radius_km, show_only_nearby_gigs, updated_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (user_id) DO UPDATE SET
			gig_radius_km = EXCLUDED.gig_radius_km,
			show_only_nearby_gigs = EXCLUDED.show_only_nearby_gigs,
			updated_at = EXCLUDED.updated_at
		WHERE user_discovery_settings_proj.updated_at <= EXCLUDED.updated_at
	`
	_, err := r.db.ExecContext(ctx, query, userID, gigRadiusKm, showOnlyNearbyGigs, updatedAt)
	return err
}
