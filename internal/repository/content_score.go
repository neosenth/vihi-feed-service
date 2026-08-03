package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// ContentScoreRepository handles content engagement projections.
type ContentScoreRepository struct {
	db *sqlx.DB
}

const contentScoreSelectColumns = `
	content_id, view_count, like_count, comment_count, share_count, bookmark_count,
	engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
	hourly_views, hourly_engagements, quality_score,
	latitude, longitude,
	passive_geo_latitude, passive_geo_longitude, passive_geo_city, passive_geo_country, passive_geo_country_code,
	creator_id, created_at, updated_at
`

type ProjectionSeedOutcome string

const (
	ProjectionSeedInserted                ProjectionSeedOutcome = "inserted"
	ProjectionSeedUpdatedPreservingCounts ProjectionSeedOutcome = "updated_preserving_counts"
)

// NewContentScoreRepository creates a new content score repository.
func NewContentScoreRepository(db *sqlx.DB) *ContentScoreRepository {
	return &ContentScoreRepository{db: db}
}

// GetContentScore retrieves score for a content item.
func (r *ContentScoreRepository) GetContentScore(ctx context.Context, contentID uuid.UUID) (*models.ContentScore, error) {
	var score models.ContentScore
	query := `
			SELECT ` + contentScoreSelectColumns + `
			FROM content_scores
			WHERE content_id = $1
		`
	err := r.db.GetContext(ctx, &score, query, contentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &score, nil
}

// GetContentScores retrieves scores for multiple content IDs.
func (r *ContentScoreRepository) GetContentScores(ctx context.Context, contentIDs []uuid.UUID) (map[uuid.UUID]*models.ContentScore, error) {
	if len(contentIDs) == 0 {
		return make(map[uuid.UUID]*models.ContentScore), nil
	}

	query, args, err := sqlx.In(`
			SELECT `+contentScoreSelectColumns+`
			FROM content_scores
			WHERE content_id IN (?)
	`, contentIDs)
	if err != nil {
		return nil, err
	}

	query = r.db.Rebind(query)
	var scores []models.ContentScore
	if err := r.db.SelectContext(ctx, &scores, query, args...); err != nil {
		return nil, err
	}

	result := make(map[uuid.UUID]*models.ContentScore, len(scores))
	for i := range scores {
		result[scores[i].ContentID] = &scores[i]
	}
	return result, nil
}

// SeedContentProjection creates or enriches lifecycle projection metadata without lowering counters.
func (r *ContentScoreRepository) SeedContentProjection(ctx context.Context, score *models.ContentScore) (ProjectionSeedOutcome, error) {
	if score == nil {
		return "", fmt.Errorf("content score is required")
	}
	outcome := ProjectionSeedInserted
	exists, err := r.projectionExists(ctx, score.ContentID)
	if err != nil {
		return "", err
	}
	if exists {
		outcome = ProjectionSeedUpdatedPreservingCounts
	}

	createdAt := score.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	query := `
			INSERT INTO content_scores (
				content_id, view_count, like_count, comment_count, share_count, bookmark_count,
				quality_score, creator_id, created_at,
				latitude, longitude, location,
				passive_geo_latitude, passive_geo_longitude, passive_geo_location,
				passive_geo_city, passive_geo_country, passive_geo_country_code
			) VALUES (
				$1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6),
				$7, $8, $9,
				$10, $11,
				CASE
					WHEN $10::double precision IS NOT NULL AND $11::double precision IS NOT NULL
					THEN ST_SetSRID(ST_MakePoint($11, $10), 4326)::GEOGRAPHY
					ELSE NULL
				END,
				$12, $13,
				CASE
					WHEN $12::double precision IS NOT NULL AND $13::double precision IS NOT NULL
					THEN ST_SetSRID(ST_MakePoint($13, $12), 4326)::GEOGRAPHY
					ELSE NULL
				END,
				$14, $15, $16
			)
			ON CONFLICT (content_id) DO UPDATE SET
				creator_id = COALESCE(content_scores.creator_id, EXCLUDED.creator_id),
				created_at = LEAST(content_scores.created_at, EXCLUDED.created_at),
				quality_score = GREATEST(content_scores.quality_score, EXCLUDED.quality_score),
				latitude = COALESCE(EXCLUDED.latitude, content_scores.latitude),
				longitude = COALESCE(EXCLUDED.longitude, content_scores.longitude),
				location = COALESCE(EXCLUDED.location, content_scores.location),
				passive_geo_latitude = COALESCE(EXCLUDED.passive_geo_latitude, content_scores.passive_geo_latitude),
				passive_geo_longitude = COALESCE(EXCLUDED.passive_geo_longitude, content_scores.passive_geo_longitude),
				passive_geo_location = COALESCE(EXCLUDED.passive_geo_location, content_scores.passive_geo_location),
				passive_geo_city = COALESCE(EXCLUDED.passive_geo_city, content_scores.passive_geo_city),
				passive_geo_country = COALESCE(EXCLUDED.passive_geo_country, content_scores.passive_geo_country),
				passive_geo_country_code = COALESCE(EXCLUDED.passive_geo_country_code, content_scores.passive_geo_country_code),
				updated_at = NOW()
		`
	_, err = r.db.ExecContext(
		ctx,
		query,
		score.ContentID,
		score.ViewCount,
		score.LikeCount,
		score.CommentCount,
		score.ShareCount,
		score.BookmarkCount,
		score.QualityScore,
		score.CreatorID,
		createdAt,
		score.Latitude,
		score.Longitude,
		score.PassiveGeoLatitude,
		score.PassiveGeoLongitude,
		score.PassiveGeoCity,
		score.PassiveGeoCountry,
		score.PassiveGeoCountryCode,
	)
	if err != nil {
		return "", err
	}
	return outcome, nil
}

func (r *ContentScoreRepository) projectionExists(ctx context.Context, contentID uuid.UUID) (bool, error) {
	var exists bool
	if err := r.db.GetContext(ctx, &exists, `SELECT EXISTS (SELECT 1 FROM content_scores WHERE content_id = $1)`, contentID); err != nil {
		return false, err
	}
	return exists, nil
}

func (r *ContentScoreRepository) IncrementLikeCount(ctx context.Context, contentID uuid.UUID, delta int) error {
	query := `
		INSERT INTO content_scores (content_id, like_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (content_id) DO UPDATE SET
			like_count = GREATEST(0, content_scores.like_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, contentID, delta)
	return err
}

func (r *ContentScoreRepository) IncrementViewCount(ctx context.Context, contentID uuid.UUID) error {
	query := `
		INSERT INTO content_scores (content_id, view_count)
		VALUES ($1, 1)
		ON CONFLICT (content_id) DO UPDATE SET
			view_count = content_scores.view_count + 1,
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, contentID)
	return err
}

func (r *ContentScoreRepository) IncrementCommentCount(ctx context.Context, contentID uuid.UUID, delta int) error {
	query := `
		INSERT INTO content_scores (content_id, comment_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (content_id) DO UPDATE SET
			comment_count = GREATEST(0, content_scores.comment_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, contentID, delta)
	return err
}

func (r *ContentScoreRepository) SetCommentCount(ctx context.Context, contentID uuid.UUID, count int64) error {
	query := `
		INSERT INTO content_scores (content_id, comment_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (content_id) DO UPDATE SET
			comment_count = GREATEST(0, EXCLUDED.comment_count),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, contentID, count)
	return err
}

func (r *ContentScoreRepository) IncrementShareCount(ctx context.Context, contentID uuid.UUID, delta int) error {
	query := `
		INSERT INTO content_scores (content_id, share_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (content_id) DO UPDATE SET
			share_count = GREATEST(0, content_scores.share_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, contentID, delta)
	return err
}

func (r *ContentScoreRepository) IncrementBookmarkCount(ctx context.Context, contentID uuid.UUID, delta int) error {
	query := `
		INSERT INTO content_scores (content_id, bookmark_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (content_id) DO UPDATE SET
			bookmark_count = GREATEST(0, content_scores.bookmark_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, contentID, delta)
	return err
}

// UpsertEngagementCounts upserts only aggregate counters, preserving other projection fields.
// It returns the number of rows it actually wrote: 1 when the row was inserted
// or a counter genuinely moved, 0 when the projection already matched. The
// merge is monotonic (GREATEST), so a counter can only change when the incoming
// value is larger — the DO UPDATE ... WHERE below says exactly that. Skipping
// the no-op write keeps updated_at (and therefore ListRecentContentIDs
// ordering) stable, and gives the backfill loop a true "found work" signal to
// drive its polling backoff.
func (r *ContentScoreRepository) UpsertEngagementCounts(ctx context.Context, contentID uuid.UUID, viewCount, likeCount, commentCount, shareCount, bookmarkCount int64) (int64, error) {
	query := `
		INSERT INTO content_scores (content_id, view_count, like_count, comment_count, share_count, bookmark_count)
		VALUES ($1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6))
		ON CONFLICT (content_id) DO UPDATE SET
			view_count = GREATEST(0, content_scores.view_count, EXCLUDED.view_count),
			like_count = GREATEST(0, content_scores.like_count, EXCLUDED.like_count),
			comment_count = GREATEST(0, content_scores.comment_count, EXCLUDED.comment_count),
			share_count = GREATEST(0, content_scores.share_count, EXCLUDED.share_count),
			bookmark_count = GREATEST(0, content_scores.bookmark_count, EXCLUDED.bookmark_count),
			updated_at = NOW()
		WHERE EXCLUDED.view_count > content_scores.view_count
			OR EXCLUDED.like_count > content_scores.like_count
			OR EXCLUDED.comment_count > content_scores.comment_count
			OR EXCLUDED.share_count > content_scores.share_count
			OR EXCLUDED.bookmark_count > content_scores.bookmark_count
	`
	res, err := r.db.ExecContext(ctx, query, contentID, viewCount, likeCount, commentCount, shareCount, bookmarkCount)
	if err != nil {
		return 0, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, nil
	}
	return affected, nil
}

// ListRecentContentIDs returns recently updated projection keys for reconciliation.
func (r *ContentScoreRepository) ListRecentContentIDs(ctx context.Context, limit int) ([]uuid.UUID, error) {
	if limit <= 0 {
		limit = 100
	}
	query := `
		SELECT content_id
		FROM content_scores
		ORDER BY updated_at DESC
		LIMIT $1
	`
	var ids []uuid.UUID
	if err := r.db.SelectContext(ctx, &ids, query, limit); err != nil {
		return nil, err
	}
	return ids, nil
}

func (r *ContentScoreRepository) GetTopContentsByQuality(ctx context.Context, limit int) ([]models.ContentScore, error) {
	query := `
			SELECT ` + contentScoreSelectColumns + `
			FROM content_scores
			WHERE quality_score > 0
			ORDER BY quality_score DESC
		LIMIT $1
	`
	var scores []models.ContentScore
	err := r.db.SelectContext(ctx, &scores, query, limit)
	return scores, err
}

func (r *ContentScoreRepository) GetNearbyContents(ctx context.Context, lat, lng float64, radiusKm float64, limit int) ([]models.ContentScore, error) {
	query := `
			SELECT *
			FROM (
				SELECT ` + contentScoreSelectColumns + `,
				       ST_Distance(
				           location,
				           ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY
				       ) / 1000.0 as distance_km
				FROM content_scores
				WHERE location IS NOT NULL
				  AND ST_DWithin(
				      location,
				      ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY,
				      $3 * 1000
				  )
				UNION ALL
				SELECT ` + contentScoreSelectColumns + `,
				       ST_Distance(
				           passive_geo_location,
				           ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY
				       ) / 1000.0 as distance_km
				FROM content_scores
				WHERE location IS NULL
				  AND passive_geo_location IS NOT NULL
				  AND ST_DWithin(
				      passive_geo_location,
				      ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY,
				      $3 * 1000
				  )
			) ranked
			ORDER BY distance_km ASC, quality_score DESC
			LIMIT $4
		`
	var scores []models.ContentScore
	err := r.db.SelectContext(ctx, &scores, query, lat, lng, radiusKm, limit)
	return scores, err
}

func (r *ContentScoreRepository) GetContentsByCreators(ctx context.Context, creatorIDs []uuid.UUID, limit int) ([]models.ContentScore, error) {
	if len(creatorIDs) == 0 {
		return nil, nil
	}

	query, args, err := sqlx.In(`
			SELECT `+contentScoreSelectColumns+`
			FROM content_scores
			WHERE creator_id IN (?)
		ORDER BY created_at DESC
		LIMIT ?
	`, creatorIDs, limit)
	if err != nil {
		return nil, err
	}

	query = r.db.Rebind(query)
	var scores []models.ContentScore
	err = r.db.SelectContext(ctx, &scores, query, args...)
	return scores, err
}

// DeleteContentProjection removes a content projection row.
func (r *ContentScoreRepository) DeleteContentProjection(ctx context.Context, contentID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM content_scores WHERE content_id = $1`, contentID)
	return err
}

func (r *ContentScoreRepository) ApplyEventOnce(ctx context.Context, eventID, eventType string, contentID *uuid.UUID, fn func() error) (bool, error) {
	if eventID == "" {
		return false, fmt.Errorf("event id is required")
	}
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var maybeContentID interface{}
	if contentID != nil && *contentID != uuid.Nil {
		maybeContentID = *contentID
	}
	result, err := tx.ExecContext(ctx, `
			INSERT INTO feed_consumed_events (event_id, event_type, content_id)
			VALUES ($1, $2, $3)
			ON CONFLICT (event_id) DO NOTHING
		`, eventID, eventType, maybeContentID)
	if err != nil {
		return false, err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if rowsAffected == 0 {
		return false, tx.Commit()
	}
	if fn != nil {
		if err := fn(); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}
