package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// FeedRepository handles pre-computed feed data
type FeedRepository struct {
	db *sqlx.DB
}

// NewFeedRepository creates a new feed repository
func NewFeedRepository(db *sqlx.DB) *FeedRepository {
	return &FeedRepository{db: db}
}

// GetUserFeed retrieves pre-computed feed for a user
func (r *FeedRepository) GetUserFeed(ctx context.Context, userID uuid.UUID, feedType string, limit, offset int) ([]models.UserFeed, error) {
	query := `
		SELECT id, user_id, feed_type, video_id, score, position, 
		       reason_type, reason_data, created_at, expires_at
		FROM user_feeds
		WHERE user_id = $1 
		  AND feed_type = $2
		  AND (expires_at IS NULL OR expires_at > NOW())
		ORDER BY position ASC
		LIMIT $3 OFFSET $4
	`
	var feeds []models.UserFeed
	err := r.db.SelectContext(ctx, &feeds, query, userID, feedType, limit, offset)
	return feeds, err
}

// SaveUserFeed saves pre-computed feed entries for a user
func (r *FeedRepository) SaveUserFeed(ctx context.Context, feeds []models.UserFeed) error {
	if len(feeds) == 0 {
		return nil
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Delete existing feed entries for this user and type
	if len(feeds) > 0 {
		_, err = tx.ExecContext(ctx, `
			DELETE FROM user_feeds 
			WHERE user_id = $1 AND feed_type = $2
		`, feeds[0].UserID, feeds[0].FeedType)
		if err != nil {
			return err
		}
	}

	// Insert new entries
	stmt, err := tx.PreparexContext(ctx, `
		INSERT INTO user_feeds (user_id, feed_type, video_id, score, position, reason_type, reason_data, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, feed := range feeds {
		_, err = stmt.ExecContext(ctx,
			feed.UserID, feed.FeedType, feed.VideoID, feed.Score, feed.Position,
			feed.ReasonType, feed.ReasonData, feed.ExpiresAt,
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// DeleteUserFeed deletes pre-computed feed for a user
func (r *FeedRepository) DeleteUserFeed(ctx context.Context, userID uuid.UUID, feedType string) error {
	query := `DELETE FROM user_feeds WHERE user_id = $1 AND feed_type = $2`
	_, err := r.db.ExecContext(ctx, query, userID, feedType)
	return err
}

// DeleteExpiredFeeds removes expired feed entries
func (r *FeedRepository) DeleteExpiredFeeds(ctx context.Context) (int64, error) {
	result, err := r.db.ExecContext(ctx, `
		DELETE FROM user_feeds WHERE expires_at IS NOT NULL AND expires_at < NOW()
	`)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// DeleteVideoFromFeeds removes a deleted video from user feed and seen snapshots.
func (r *FeedRepository) DeleteVideoFromFeeds(ctx context.Context, videoID uuid.UUID) error {
	if _, err := r.db.ExecContext(ctx, `DELETE FROM user_feeds WHERE video_id = $1`, videoID); err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, `DELETE FROM seen_videos WHERE video_id = $1`, videoID); err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, `DELETE FROM trending_videos WHERE video_id = $1`, videoID); err != nil {
		return err
	}
	return nil
}

// MarkVideoSeen marks a video as seen by a user
func (r *FeedRepository) MarkVideoSeen(ctx context.Context, seen *models.SeenVideo) error {
	query := `
		INSERT INTO seen_videos (user_id, video_id, watch_time_ms, watch_percentage, seen_at)
		VALUES ($1, $2, $3, $4, NOW())
		ON CONFLICT (user_id, video_id) DO UPDATE SET
			watch_time_ms = GREATEST(seen_videos.watch_time_ms, EXCLUDED.watch_time_ms),
			watch_percentage = GREATEST(seen_videos.watch_percentage, EXCLUDED.watch_percentage),
			seen_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query,
		seen.UserID, seen.VideoID, seen.WatchTimeMs, seen.WatchPercentage,
	)
	return err
}

// BatchMarkVideosSeen marks multiple videos as seen
func (r *FeedRepository) BatchMarkVideosSeen(ctx context.Context, videos []models.SeenVideo) error {
	if len(videos) == 0 {
		return nil
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PreparexContext(ctx, `
		INSERT INTO seen_videos (user_id, video_id, watch_time_ms, watch_percentage, seen_at)
		VALUES ($1, $2, $3, $4, NOW())
		ON CONFLICT (user_id, video_id) DO UPDATE SET
			watch_time_ms = GREATEST(seen_videos.watch_time_ms, EXCLUDED.watch_time_ms),
			watch_percentage = GREATEST(seen_videos.watch_percentage, EXCLUDED.watch_percentage),
			seen_at = NOW()
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, v := range videos {
		_, err = stmt.ExecContext(ctx, v.UserID, v.VideoID, v.WatchTimeMs, v.WatchPercentage)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// GetSeenVideoIDs returns IDs of videos user has seen
func (r *FeedRepository) GetSeenVideoIDs(ctx context.Context, userID uuid.UUID, videoIDs []uuid.UUID) (map[uuid.UUID]bool, error) {
	if len(videoIDs) == 0 {
		return make(map[uuid.UUID]bool), nil
	}

	query, args, err := sqlx.In(`
		SELECT video_id FROM seen_videos
		WHERE user_id = ? AND video_id IN (?)
	`, userID, videoIDs)
	if err != nil {
		return nil, err
	}

	query = r.db.Rebind(query)
	var seenIDs []uuid.UUID
	if err := r.db.SelectContext(ctx, &seenIDs, query, args...); err != nil {
		return nil, err
	}

	result := make(map[uuid.UUID]bool, len(seenIDs))
	for _, id := range seenIDs {
		result[id] = true
	}
	return result, nil
}

// GetRecentSeenVideoIDs returns recently seen video IDs for a user
func (r *FeedRepository) GetRecentSeenVideoIDs(ctx context.Context, userID uuid.UUID, limit int) ([]uuid.UUID, error) {
	query := `
		SELECT video_id FROM seen_videos
		WHERE user_id = $1
		ORDER BY seen_at DESC
		LIMIT $2
	`
	var videoIDs []uuid.UUID
	err := r.db.SelectContext(ctx, &videoIDs, query, userID, limit)
	return videoIDs, err
}

// CleanupSeenVideos deletes seen videos older than the specified retention period
func (r *FeedRepository) CleanupSeenVideos(ctx context.Context, retentionDays int) error {
	query := `
		DELETE FROM seen_videos
		WHERE seen_at < NOW() - make_interval(days => $1)
	`
	_, err := r.db.ExecContext(ctx, query, retentionDays)
	return err
}

// HideContent hides content from user's feed
func (r *FeedRepository) HideContent(ctx context.Context, hidden *models.HiddenContent) error {
	query := `
		INSERT INTO hidden_content (user_id, content_type, content_id, reason)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (user_id, content_type, content_id) DO NOTHING
	`
	_, err := r.db.ExecContext(ctx, query,
		hidden.UserID, hidden.ContentType, hidden.ContentID, hidden.Reason,
	)
	return err
}

// GetHiddenContent returns all hidden content for a user
func (r *FeedRepository) GetHiddenContent(ctx context.Context, userID uuid.UUID, contentType string) ([]models.HiddenContent, error) {
	query := `
		SELECT id, user_id, content_type, content_id, reason, hidden_at
		FROM hidden_content
		WHERE user_id = $1 AND content_type = $2
	`
	var hidden []models.HiddenContent
	err := r.db.SelectContext(ctx, &hidden, query, userID, contentType)
	return hidden, err
}

// GetHiddenVideoIDs returns IDs of videos hidden by user
func (r *FeedRepository) GetHiddenVideoIDs(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error) {
	query := `
		SELECT content_id::UUID FROM hidden_content
		WHERE user_id = $1 AND content_type = 'video'
	`
	var videoIDs []uuid.UUID
	err := r.db.SelectContext(ctx, &videoIDs, query, userID)
	return videoIDs, err
}

// GetHiddenCreatorIDs returns IDs of creators hidden by user
func (r *FeedRepository) GetHiddenCreatorIDs(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error) {
	query := `
		SELECT content_id::UUID FROM hidden_content
		WHERE user_id = $1 AND content_type = 'creator'
	`
	var creatorIDs []uuid.UUID
	err := r.db.SelectContext(ctx, &creatorIDs, query, userID)
	return creatorIDs, err
}

// SaveFeedImpression records what was shown to a user
func (r *FeedRepository) SaveFeedImpression(ctx context.Context, imp *models.FeedImpression) error {
	query := `
		INSERT INTO feed_impressions (user_id, video_id, feed_type, position, reason_type, score, session_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`
	_, err := r.db.ExecContext(ctx, query,
		imp.UserID, imp.VideoID, imp.FeedType, imp.Position,
		imp.ReasonType, imp.Score, imp.SessionID,
	)
	return err
}

// BatchSaveFeedImpressions records multiple impressions
func (r *FeedRepository) BatchSaveFeedImpressions(ctx context.Context, impressions []models.FeedImpression) error {
	if len(impressions) == 0 {
		return nil
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PreparexContext(ctx, `
		INSERT INTO feed_impressions (user_id, video_id, feed_type, position, reason_type, score, session_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, imp := range impressions {
		_, err = stmt.ExecContext(ctx,
			imp.UserID, imp.VideoID, imp.FeedType, imp.Position,
			imp.ReasonType, imp.Score, imp.SessionID,
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// GetTrendingVideos returns trending videos for a period
func (r *FeedRepository) GetTrendingVideos(ctx context.Context, period string, region string, limit, offset int) ([]models.TrendingVideo, error) {
	var query string
	var args []interface{}

	if region == "" {
		query = `
			SELECT id, video_id, period, region, score, rank, 
			       view_velocity, engagement_velocity, calculated_at
			FROM trending_videos
			WHERE period = $1 AND region IS NULL
			ORDER BY rank ASC
			LIMIT $2 OFFSET $3
		`
		args = []interface{}{period, limit, offset}
	} else {
		query = `
			SELECT id, video_id, period, region, score, rank, 
			       view_velocity, engagement_velocity, calculated_at
			FROM trending_videos
			WHERE period = $1 AND region = $2
			ORDER BY rank ASC
			LIMIT $3 OFFSET $4
		`
		args = []interface{}{period, region, limit, offset}
	}

	var trending []models.TrendingVideo
	err := r.db.SelectContext(ctx, &trending, query, args...)
	return trending, err
}

// SaveTrendingVideos saves computed trending videos
func (r *FeedRepository) SaveTrendingVideos(ctx context.Context, videos []models.TrendingVideo) error {
	if len(videos) == 0 {
		return nil
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Delete existing trending for this period/region
	first := videos[0]
	if first.Region.Valid {
		_, err = tx.ExecContext(ctx, `
			DELETE FROM trending_videos WHERE period = $1 AND region = $2
		`, first.Period, first.Region.String)
	} else {
		_, err = tx.ExecContext(ctx, `
			DELETE FROM trending_videos WHERE period = $1 AND region IS NULL
		`, first.Period)
	}
	if err != nil {
		return err
	}

	stmt, err := tx.PreparexContext(ctx, `
		INSERT INTO trending_videos (video_id, period, region, score, rank, view_velocity, engagement_velocity)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, v := range videos {
		_, err = stmt.ExecContext(ctx,
			v.VideoID, v.Period, v.Region, v.Score, v.Rank,
			v.ViewVelocity, v.EngagementVelocity,
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// GetUserPreferences returns user's content preferences
func (r *FeedRepository) GetUserPreferences(ctx context.Context, userID uuid.UUID) ([]models.UserPreference, error) {
	query := `
		SELECT user_id, category, preference_level, updated_at
		FROM user_preferences
		WHERE user_id = $1
	`
	var prefs []models.UserPreference
	err := r.db.SelectContext(ctx, &prefs, query, userID)
	return prefs, err
}

// SaveUserPreferences saves user's content preferences
func (r *FeedRepository) SaveUserPreferences(ctx context.Context, prefs []models.UserPreference) error {
	if len(prefs) == 0 {
		return nil
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PreparexContext(ctx, `
		INSERT INTO user_preferences (user_id, category, preference_level, updated_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (user_id, category) DO UPDATE SET
			preference_level = EXCLUDED.preference_level,
			updated_at = NOW()
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, p := range prefs {
		_, err = stmt.ExecContext(ctx, p.UserID, p.Category, p.PreferenceLevel)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// GetUserEngagementProfile returns user's engagement profile
func (r *FeedRepository) GetUserEngagementProfile(ctx context.Context, userID uuid.UUID) (*models.UserEngagementProfile, error) {
	var profile models.UserEngagementProfile
	query := `
		SELECT user_id, category_affinities, hashtag_affinities, sound_affinities, creator_affinities,
		       avg_watch_time_seconds, avg_session_length_minutes, avg_videos_per_session,
		       like_rate, comment_rate, share_rate,
		       total_watch_time_ms, total_videos_watched, total_likes, total_comments, total_shares,
		       last_active_at, created_at, updated_at
		FROM user_engagement_profiles
		WHERE user_id = $1
	`
	err := r.db.GetContext(ctx, &profile, query, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &profile, nil
}

// UpsertUserEngagementProfile updates or inserts user's engagement profile
func (r *FeedRepository) UpsertUserEngagementProfile(ctx context.Context, profile *models.UserEngagementProfile) error {
	catJSON, _ := json.Marshal(profile.CategoryAffinities)
	hashJSON, _ := json.Marshal(profile.HashtagAffinities)
	soundJSON, _ := json.Marshal(profile.SoundAffinities)
	creatorJSON, _ := json.Marshal(profile.CreatorAffinities)

	query := `
		INSERT INTO user_engagement_profiles (
			user_id, category_affinities, hashtag_affinities, sound_affinities, creator_affinities,
			avg_watch_time_seconds, avg_session_length_minutes, avg_videos_per_session,
			like_rate, comment_rate, share_rate,
			total_watch_time_ms, total_videos_watched, total_likes, total_comments, total_shares,
			last_active_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		ON CONFLICT (user_id) DO UPDATE SET
			category_affinities = EXCLUDED.category_affinities,
			hashtag_affinities = EXCLUDED.hashtag_affinities,
			sound_affinities = EXCLUDED.sound_affinities,
			creator_affinities = EXCLUDED.creator_affinities,
			avg_watch_time_seconds = EXCLUDED.avg_watch_time_seconds,
			avg_session_length_minutes = EXCLUDED.avg_session_length_minutes,
			avg_videos_per_session = EXCLUDED.avg_videos_per_session,
			like_rate = EXCLUDED.like_rate,
			comment_rate = EXCLUDED.comment_rate,
			share_rate = EXCLUDED.share_rate,
			total_watch_time_ms = EXCLUDED.total_watch_time_ms,
			total_videos_watched = EXCLUDED.total_videos_watched,
			total_likes = EXCLUDED.total_likes,
			total_comments = EXCLUDED.total_comments,
			total_shares = EXCLUDED.total_shares,
			last_active_at = EXCLUDED.last_active_at,
			updated_at = NOW()
	`
	_, err := r.db.ExecContext(ctx, query,
		profile.UserID, catJSON, hashJSON, soundJSON, creatorJSON,
		profile.AvgWatchTimeSeconds, profile.AvgSessionLengthMinutes, profile.AvgVideosPerSession,
		profile.LikeRate, profile.CommentRate, profile.ShareRate,
		profile.TotalWatchTimeMs, profile.TotalVideosWatched, profile.TotalLikes,
		profile.TotalComments, profile.TotalShares, time.Now(),
	)
	return err
}
