package repository

import (
	"context"
	"database/sql"
	"errors"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/pgvector/pgvector-go"
)

// VideoScoreRepository handles video engagement scores
type VideoScoreRepository struct {
	db *sqlx.DB
}

// NewVideoScoreRepository creates a new video score repository
func NewVideoScoreRepository(db *sqlx.DB) *VideoScoreRepository {
	return &VideoScoreRepository{db: db}
}

// GetVideoScore retrieves score for a video
func (r *VideoScoreRepository) GetVideoScore(ctx context.Context, videoID uuid.UUID) (*models.VideoScore, error) {
	var score models.VideoScore
	query := `
		SELECT video_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, embedding, creator_id, created_at, updated_at
		FROM video_scores
		WHERE video_id = $1
	`
	err := r.db.GetContext(ctx, &score, query, videoID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &score, nil
}

// GetVideoScores retrieves scores for multiple videos
func (r *VideoScoreRepository) GetVideoScores(ctx context.Context, videoIDs []uuid.UUID) (map[uuid.UUID]*models.VideoScore, error) {
	if len(videoIDs) == 0 {
		return make(map[uuid.UUID]*models.VideoScore), nil
	}

	query, args, err := sqlx.In(`
		SELECT video_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, embedding, creator_id, created_at, updated_at
		FROM video_scores
		WHERE video_id IN (?)
	`, videoIDs)
	if err != nil {
		return nil, err
	}

	query = r.db.Rebind(query)
	var scores []models.VideoScore
	if err := r.db.SelectContext(ctx, &scores, query, args...); err != nil {
		return nil, err
	}

	result := make(map[uuid.UUID]*models.VideoScore, len(scores))
	for i := range scores {
		result[scores[i].VideoID] = &scores[i]
	}
	return result, nil
}

// embeddingForDB returns a value suitable for the vector(512) column. lib/pq does not support
// []float32; pgvector-go implements driver.Valuer for pgvector.Vector. We pass nil for NULL.
func embeddingForDB(e []float32) interface{} {
	if len(e) == 0 {
		return nil
	}
	return pgvector.NewVector(e)
}

// UpsertVideoScore updates or inserts a video score.
// PostGIS: $14=lat, $15=lon. ST_MakePoint(x,y) uses x=longitude, y=latitude (PostGIS convention).
// ::float8 casts are required so lib/pq can determine parameter types ("could not determine data type" otherwise).
func (r *VideoScoreRepository) UpsertVideoScore(ctx context.Context, score *models.VideoScore) error {
	query := `
		INSERT INTO video_scores (
			video_id, view_count, like_count, comment_count, share_count, bookmark_count,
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
		ON CONFLICT (video_id) DO UPDATE SET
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
		score.VideoID, score.ViewCount, score.LikeCount, score.CommentCount,
		score.ShareCount, score.BookmarkCount, score.EngagementRate, score.CompletionRate,
		score.AvgWatchPercentage, score.SkipRate, score.HourlyViews, score.HourlyEngagements,
		score.QualityScore, score.Latitude, score.Longitude,
		embeddingForDB(score.Embedding), score.CreatorID,
	)
	return err
}

// IncrementLikeCount increments the like count for a video
func (r *VideoScoreRepository) IncrementLikeCount(ctx context.Context, videoID uuid.UUID, delta int) error {
	query := `
		INSERT INTO video_scores (video_id, like_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (video_id) DO UPDATE SET
			like_count = GREATEST(0, video_scores.like_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID, delta)
	return err
}

// IncrementViewCount increments the view count for a video
func (r *VideoScoreRepository) IncrementViewCount(ctx context.Context, videoID uuid.UUID) error {
	query := `
		INSERT INTO video_scores (video_id, view_count)
		VALUES ($1, 1)
		ON CONFLICT (video_id) DO UPDATE SET
			view_count = video_scores.view_count + 1,
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID)
	return err
}

// IncrementCommentCount increments the comment count for a video
func (r *VideoScoreRepository) IncrementCommentCount(ctx context.Context, videoID uuid.UUID, delta int) error {
	query := `
		INSERT INTO video_scores (video_id, comment_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (video_id) DO UPDATE SET
			comment_count = GREATEST(0, video_scores.comment_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID, delta)
	return err
}

// SetCommentCount sets comment_count to an authoritative absolute value.
func (r *VideoScoreRepository) SetCommentCount(ctx context.Context, videoID uuid.UUID, count int64) error {
	query := `
		INSERT INTO video_scores (video_id, comment_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (video_id) DO UPDATE SET
			comment_count = GREATEST(0, EXCLUDED.comment_count),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID, count)
	return err
}

// IncrementShareCount increments or decrements the share count for a video.
func (r *VideoScoreRepository) IncrementShareCount(ctx context.Context, videoID uuid.UUID, delta int) error {
	query := `
		INSERT INTO video_scores (video_id, share_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (video_id) DO UPDATE SET
			share_count = GREATEST(0, video_scores.share_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID, delta)
	return err
}

// IncrementBookmarkCount increments or decrements bookmark count for a video.
func (r *VideoScoreRepository) IncrementBookmarkCount(ctx context.Context, videoID uuid.UUID, delta int) error {
	query := `
		INSERT INTO video_scores (video_id, bookmark_count)
		VALUES ($1, GREATEST(0, $2))
		ON CONFLICT (video_id) DO UPDATE SET
			bookmark_count = GREATEST(0, video_scores.bookmark_count + $2),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID, delta)
	return err
}

// UpsertEngagementCounts upserts only aggregate counters, preserving other projection fields.
func (r *VideoScoreRepository) UpsertEngagementCounts(ctx context.Context, videoID uuid.UUID, viewCount, likeCount, commentCount, shareCount, bookmarkCount int64) error {
	query := `
		INSERT INTO video_scores (video_id, view_count, like_count, comment_count, share_count, bookmark_count)
		VALUES ($1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6))
		ON CONFLICT (video_id) DO UPDATE SET
			view_count = GREATEST(0, video_scores.view_count, EXCLUDED.view_count),
			like_count = GREATEST(0, video_scores.like_count, EXCLUDED.like_count),
			comment_count = GREATEST(0, video_scores.comment_count, EXCLUDED.comment_count),
			share_count = GREATEST(0, video_scores.share_count, EXCLUDED.share_count),
			bookmark_count = GREATEST(0, video_scores.bookmark_count, EXCLUDED.bookmark_count),
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query, videoID, viewCount, likeCount, commentCount, shareCount, bookmarkCount)
	return err
}

// ListRecentVideoIDs returns recently updated projection keys for periodic reconciliation.
func (r *VideoScoreRepository) ListRecentVideoIDs(ctx context.Context, limit int) ([]uuid.UUID, error) {
	if limit <= 0 {
		limit = 100
	}
	query := `
		SELECT video_id
		FROM video_scores
		ORDER BY updated_at DESC
		LIMIT $1
	`
	var ids []uuid.UUID
	if err := r.db.SelectContext(ctx, &ids, query, limit); err != nil {
		return nil, err
	}
	return ids, nil
}

// GetTopVideosByQuality returns top videos by quality score
func (r *VideoScoreRepository) GetTopVideosByQuality(ctx context.Context, limit int) ([]models.VideoScore, error) {
	query := `
		SELECT video_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at
		FROM video_scores
		WHERE quality_score > 0
		ORDER BY quality_score DESC
		LIMIT $1
	`
	var scores []models.VideoScore
	err := r.db.SelectContext(ctx, &scores, query, limit)
	return scores, err
}

// GetNearbyVideos returns videos near a location
func (r *VideoScoreRepository) GetNearbyVideos(ctx context.Context, lat, lng float64, radiusKm float64, limit int) ([]models.VideoScore, error) {
	query := `
		SELECT video_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at,
		       ST_Distance(
		           location,
		           ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY
		       ) / 1000.0 as distance_km
		FROM video_scores
		WHERE location IS NOT NULL
		  AND ST_DWithin(
		      location,
		      ST_SetSRID(ST_MakePoint($2, $1), 4326)::GEOGRAPHY,
		      $3 * 1000
		  )
		ORDER BY distance_km ASC, quality_score DESC
		LIMIT $4
	`
	var scores []models.VideoScore
	err := r.db.SelectContext(ctx, &scores, query, lat, lng, radiusKm, limit)
	return scores, err
}

// GetVideosByCreators returns recent videos from specified creators
func (r *VideoScoreRepository) GetVideosByCreators(ctx context.Context, creatorIDs []uuid.UUID, limit int) ([]models.VideoScore, error) {
	if len(creatorIDs) == 0 {
		return nil, nil
	}

	query, args, err := sqlx.In(`
		SELECT video_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at
		FROM video_scores
		WHERE creator_id IN (?)
		ORDER BY created_at DESC
		LIMIT ?
	`, creatorIDs, limit)
	if err != nil {
		return nil, err
	}

	query = r.db.Rebind(query)
	var scores []models.VideoScore
	err = r.db.SelectContext(ctx, &scores, query, args...)
	return scores, err
}

// DeleteVideoProjection removes a video's projection row from video_scores.
func (r *VideoScoreRepository) DeleteVideoProjection(ctx context.Context, videoID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM video_scores WHERE video_id = $1`, videoID)
	return err
}
