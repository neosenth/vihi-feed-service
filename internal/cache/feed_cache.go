package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// FeedCache handles Redis caching for feeds
type FeedCache struct {
	client    *redis.Client
	keyPrefix string
}

// NewFeedCache creates a new feed cache
func NewFeedCache(client *redis.Client, keyPrefix string) *FeedCache {
	return &FeedCache{
		client:    client,
		keyPrefix: keyPrefix,
	}
}

// Key prefixes
const (
	keyPrefixFeed       = "feed:"
	keyPrefixTrending   = "trending:"
	keyPrefixUserLoc    = "user_loc:"
	keyPrefixVideoScore = "video_score:"
)

// formatKey formats the key with the configured prefix
func (c *FeedCache) formatKey(key string) string {
	if c.keyPrefix == "" {
		return key
	}
	// Ensure there's a separator if the prefix doesn't end with one and key doesn't start with one
	// But simple concatenation is often preferred if conventions are strict.
	// Given typical redis patterns "prefix:key", and the existing constants have colons "feed:",
	// we want "app_prefix:feed:userID".
	return fmt.Sprintf("%s:%s", c.keyPrefix, key)
}

// Feed cache methods

// GetFeed retrieves cached feed
func (c *FeedCache) GetFeed(ctx context.Context, userID uuid.UUID, feedType string) ([]models.FeedVideo, error) {
	key := c.formatKey(fmt.Sprintf("%s%s:%s", keyPrefixFeed, feedType, userID.String()))

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var videos []models.FeedVideo
	if err := json.Unmarshal(data, &videos); err != nil {
		return nil, err
	}
	return videos, nil
}

// SetFeed caches a feed
func (c *FeedCache) SetFeed(ctx context.Context, userID uuid.UUID, feedType string, videos []models.FeedVideo, ttl time.Duration) error {
	key := c.formatKey(fmt.Sprintf("%s%s:%s", keyPrefixFeed, feedType, userID.String()))

	data, err := json.Marshal(videos)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

// InvalidateFeed removes cached feed
func (c *FeedCache) InvalidateFeed(ctx context.Context, userID uuid.UUID, feedType string) error {
	key := c.formatKey(fmt.Sprintf("%s%s:%s", keyPrefixFeed, feedType, userID.String()))
	return c.client.Del(ctx, key).Err()
}

// InvalidateAllFeeds removes all cached feeds for a user
func (c *FeedCache) InvalidateAllFeeds(ctx context.Context, userID uuid.UUID) error {
	// Note: Keys(pattern) scanning with prefix requires careful pattern construction
	// pattern should be prefix + existing_pattern
	pattern := c.formatKey(fmt.Sprintf("%s*:%s", keyPrefixFeed, userID.String()))
	keys, err := c.client.Keys(ctx, pattern).Result()
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	return c.client.Del(ctx, keys...).Err()
}

// Trending cache methods

// GetTrending retrieves cached trending videos
func (c *FeedCache) GetTrending(ctx context.Context, period, region string) ([]models.FeedVideo, error) {
	suffix := fmt.Sprintf("%s%s:%s", keyPrefixTrending, period, region)
	if region == "" {
		suffix = fmt.Sprintf("%s%s:global", keyPrefixTrending, period)
	}
	key := c.formatKey(suffix)

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var videos []models.FeedVideo
	if err := json.Unmarshal(data, &videos); err != nil {
		return nil, err
	}
	return videos, nil
}

// SetTrending caches trending videos
func (c *FeedCache) SetTrending(ctx context.Context, period, region string, videos []models.FeedVideo, ttl time.Duration) error {
	suffix := fmt.Sprintf("%s%s:%s", keyPrefixTrending, period, region)
	if region == "" {
		suffix = fmt.Sprintf("%s%s:global", keyPrefixTrending, period)
	}
	key := c.formatKey(suffix)

	data, err := json.Marshal(videos)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

// User location cache methods

// GetUserLocation retrieves cached user location
func (c *FeedCache) GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.Location, error) {
	key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixUserLoc, userID.String()))

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var loc models.Location
	if err := json.Unmarshal(data, &loc); err != nil {
		return nil, err
	}
	return &loc, nil
}

// SetUserLocation caches user location
func (c *FeedCache) SetUserLocation(ctx context.Context, userID uuid.UUID, loc *models.Location, ttl time.Duration) error {
	key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixUserLoc, userID.String()))

	data, err := json.Marshal(loc)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

// Video score cache methods

// GetVideoScores retrieves cached video scores
func (c *FeedCache) GetVideoScores(ctx context.Context, videoIDs []uuid.UUID) (map[uuid.UUID]*models.VideoScore, []uuid.UUID, error) {
	if len(videoIDs) == 0 {
		return make(map[uuid.UUID]*models.VideoScore), nil, nil
	}

	pipe := c.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(videoIDs))

	for i, id := range videoIDs {
		key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixVideoScore, id.String()))
		cmds[i] = pipe.Get(ctx, key)
	}

	_, err := pipe.Exec(ctx)
	if err != nil && err != redis.Nil {
		// Some keys may not exist, continue processing
	}

	scores := make(map[uuid.UUID]*models.VideoScore)
	var missing []uuid.UUID

	for i, cmd := range cmds {
		data, err := cmd.Bytes()
		if err != nil {
			if err == redis.Nil {
				missing = append(missing, videoIDs[i])
				continue
			}
			continue
		}

		var score models.VideoScore
		if err := json.Unmarshal(data, &score); err != nil {
			missing = append(missing, videoIDs[i])
			continue
		}
		scores[videoIDs[i]] = &score
	}

	return scores, missing, nil
}

// SetVideoScores caches multiple video scores
func (c *FeedCache) SetVideoScores(ctx context.Context, scores map[uuid.UUID]*models.VideoScore, ttl time.Duration) error {
	if len(scores) == 0 {
		return nil
	}

	pipe := c.client.Pipeline()

	for id, score := range scores {
		key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixVideoScore, id.String()))
		data, err := json.Marshal(score)
		if err != nil {
			continue
		}
		pipe.Set(ctx, key, data, ttl)
	}

	_, err := pipe.Exec(ctx)
	return err
}

// Seen videos (using HyperLogLog for efficiency)

// AddSeenVideo adds a video to user's seen set
func (c *FeedCache) AddSeenVideo(ctx context.Context, userID, videoID uuid.UUID) error {
	key := c.formatKey(fmt.Sprintf("seen:%s", userID.String()))
	return c.client.PFAdd(ctx, key, videoID.String()).Err()
}

// GetSeenCount returns approximate count of seen videos
func (c *FeedCache) GetSeenCount(ctx context.Context, userID uuid.UUID) (int64, error) {
	key := c.formatKey(fmt.Sprintf("seen:%s", userID.String()))
	return c.client.PFCount(ctx, key).Result()
}

// Session tracking

// SetFeedSession stores session data
func (c *FeedCache) SetFeedSession(ctx context.Context, sessionID string, data map[string]interface{}, ttl time.Duration) error {
	key := c.formatKey(fmt.Sprintf("session:%s", sessionID))
	jsonData, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, key, jsonData, ttl).Err()
}

// GetFeedSession retrieves session data
func (c *FeedCache) GetFeedSession(ctx context.Context, sessionID string) (map[string]interface{}, error) {
	key := c.formatKey(fmt.Sprintf("session:%s", sessionID))
	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var result map[string]interface{}
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, err
	}
	return result, nil
}
