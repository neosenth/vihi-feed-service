package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/pgvector/pgvector-go"
)

// ContentScoreRepository handles content engagement projections.
type ContentScoreRepository struct {
	db *sqlx.DB
}

// NewContentScoreRepository creates a new content score repository.
func NewContentScoreRepository(db *sqlx.DB) *ContentScoreRepository {
	return &ContentScoreRepository{db: db}
}

// GetContentScore retrieves score for a content item.
func (r *ContentScoreRepository) GetContentScore(ctx context.Context, contentID uuid.UUID) (*models.ContentScore, error) {
	var score models.ContentScore
	query := `
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, embedding, creator_id, created_at, updated_at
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
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, embedding, creator_id, created_at, updated_at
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

func embeddingForDB(e []float32) interface{} {
	if len(e) == 0 {
		return nil
	}
	return pgvector.NewVector(e)
}

// UpsertContentScore updates or inserts a content score projection.
func (r *ContentScoreRepository) UpsertContentScore(ctx context.Context, score *models.ContentScore) error {
	query := `
		INSERT INTO content_scores (
			content_id, view_count, like_count, comment_count, share_count, bookmark_count,
			engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
			hourly_views, hourly_engagements, quality_score,
			latitude, longitude, location, embedding, creator_id
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::float8, $15::float8,
			CASE WHEN $14 IS NOT NULL AND $15 IS NOT NULL
			     THEN ST_SetSRID(ST_MakePoint($15::float8, $14::float8), 4326)::geography
			     ELSE NULL END,
			$16, $17
		)
		ON CONFLICT (content_id) DO UPDATE SET
			view_count = EXCLUDED.view_count,
			like_count = EXCLUDED.like_count,
			comment_count = EXCLUDED.comment_count,
			share_count = EXCLUDED.share_count,
			bookmark_count = EXCLUDED.bookmark_count,
			engagement_rate = EXCLUDED.engagement_rate,
			completion_rate = EXCLUDED.completion_rate,
			avg_watch_percentage = EXCLUDED.avg_watch_percentage,
			skip_rate = EXCLUDED.skip_rate,
			hourly_views = EXCLUDED.hourly_views,
			hourly_engagements = EXCLUDED.hourly_engagements,
			quality_score = EXCLUDED.quality_score,
			latitude = EXCLUDED.latitude,
			longitude = EXCLUDED.longitude,
			location = EXCLUDED.location,
			embedding = EXCLUDED.embedding,
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query,
		score.ContentID, score.ViewCount, score.LikeCount, score.CommentCount,
		score.ShareCount, score.BookmarkCount, score.EngagementRate, score.CompletionRate,
		score.AvgWatchPercentage, score.SkipRate, score.HourlyViews, score.HourlyEngagements,
		score.QualityScore, score.Latitude, score.Longitude,
		embeddingForDB(score.Embedding), score.CreatorID,
	)
	return err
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
func (r *ContentScoreRepository) UpsertEngagementCounts(ctx context.Context, contentID uuid.UUID, viewCount, likeCount, commentCount, shareCount, bookmarkCount int64) error {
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
	`
	_, err := r.db.ExecContext(ctx, query, contentID, viewCount, likeCount, commentCount, shareCount, bookmarkCount)
	return err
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
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at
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
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at,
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
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at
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

func (r *ContentScoreRepository) ApplyEventOnce(ctx context.Context, eventID, eventType string, contentID *uuid.UUID, fn func() error) error {
	if eventID == "" {
		return fmt.Errorf("event id is required")
	}
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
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
		return err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return tx.Commit()
	}
	if fn != nil {
		if err := fn(); err != nil {
			return err
		}
	}
	return tx.Commit()
}
