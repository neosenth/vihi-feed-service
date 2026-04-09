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

func (c *FeedCache) available() bool {
	return c != nil && c.client != nil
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
	keyPrefixFeed            = "feed:"
	keyPrefixTrending        = "trending:"
	keyPrefixUserLoc         = "user_loc:"
	keyPrefixDiscovery       = "discovery_settings:"
	keyPrefixDiscoverHome    = "discover_home:"
	keyPrefixDiscoverSection = "discover_section:"
	keyPrefixContentScore    = "content_score:"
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

func (c *FeedCache) feedKey(userID uuid.UUID, feedType, variant string) string {
	base := fmt.Sprintf("%s%s:%s", keyPrefixFeed, feedType, userID.String())
	if variant != "" {
		base = fmt.Sprintf("%s:%s", base, variant)
	}
	return c.formatKey(base)
}

// GetFeed retrieves cached feed
func (c *FeedCache) GetFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) ([]models.FeedContent, error) {
	if !c.available() {
		return nil, nil
	}
	key := c.feedKey(userID, feedType, variant)

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var videos []models.FeedContent
	if err := json.Unmarshal(data, &videos); err != nil {
		return nil, err
	}
	return videos, nil
}

// SetFeed caches a feed
func (c *FeedCache) SetFeed(ctx context.Context, userID uuid.UUID, feedType, variant string, videos []models.FeedContent, ttl time.Duration) error {
	if !c.available() {
		return nil
	}
	key := c.feedKey(userID, feedType, variant)

	data, err := json.Marshal(videos)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

// InvalidateFeed removes cached feed
func (c *FeedCache) InvalidateFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) error {
	if !c.available() {
		return nil
	}
	if variant != "" {
		key := c.feedKey(userID, feedType, variant)
		return c.client.Del(ctx, key).Err()
	}
	pattern := c.formatKey(fmt.Sprintf("%s%s:%s:*", keyPrefixFeed, feedType, userID.String()))
	return c.scanDelete(ctx, pattern)
}

func (c *FeedCache) scanDelete(ctx context.Context, pattern string) error {
	if !c.available() {
		return nil
	}
	var cursor uint64
	for {
		keys, next, err := c.client.Scan(ctx, cursor, pattern, 500).Result()
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := c.client.Del(ctx, keys...).Err(); err != nil {
				return err
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return nil
}

// InvalidateAllFeeds removes all cached feeds for a user
func (c *FeedCache) InvalidateAllFeeds(ctx context.Context, userID uuid.UUID) error {
	if !c.available() {
		return nil
	}
	pattern := c.formatKey(fmt.Sprintf("%s*:%s:*", keyPrefixFeed, userID.String()))
	return c.scanDelete(ctx, pattern)
}

// InvalidateAllFeedCaches removes all cached user feeds globally.
func (c *FeedCache) InvalidateAllFeedCaches(ctx context.Context) error {
	if !c.available() {
		return nil
	}
	pattern := c.formatKey(fmt.Sprintf("%s*", keyPrefixFeed))
	return c.scanDelete(ctx, pattern)
}

// Trending cache methods

// GetTrending retrieves cached trending videos
func (c *FeedCache) GetTrending(ctx context.Context, period, region string) ([]models.FeedContent, error) {
	if !c.available() {
		return nil, nil
	}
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

	var videos []models.FeedContent
	if err := json.Unmarshal(data, &videos); err != nil {
		return nil, err
	}
	return videos, nil
}

// SetTrending caches trending videos
func (c *FeedCache) SetTrending(ctx context.Context, period, region string, videos []models.FeedContent, ttl time.Duration) error {
	if !c.available() {
		return nil
	}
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

// InvalidateTrending removes cached trending feeds. Empty args invalidate all trending caches.
func (c *FeedCache) InvalidateTrending(ctx context.Context, period, region string) error {
	if !c.available() {
		return nil
	}
	if period != "" {
		suffix := fmt.Sprintf("%s%s:%s", keyPrefixTrending, period, region)
		if region == "" {
			suffix = fmt.Sprintf("%s%s:global", keyPrefixTrending, period)
		}
		return c.client.Del(ctx, c.formatKey(suffix)).Err()
	}
	return c.scanDelete(ctx, c.formatKey(fmt.Sprintf("%s*", keyPrefixTrending)))
}

// User location cache methods

// GetUserLocation retrieves cached user location
func (c *FeedCache) GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.Location, error) {
	if !c.available() {
		return nil, nil
	}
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
	if !c.available() {
		return nil
	}
	key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixUserLoc, userID.String()))

	data, err := json.Marshal(loc)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

// GetFeedDiscoverySettings retrieves cached discovery settings for a user.
func (c *FeedCache) GetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) (*models.FeedDiscoverySettings, error) {
	if !c.available() {
		return nil, nil
	}
	key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixDiscovery, userID.String()))

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var settings models.FeedDiscoverySettings
	if err := json.Unmarshal(data, &settings); err != nil {
		return nil, err
	}
	return &settings, nil
}

// SetFeedDiscoverySettings caches discovery settings for a user.
func (c *FeedCache) SetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID, settings *models.FeedDiscoverySettings, ttl time.Duration) error {
	if !c.available() {
		return nil
	}
	key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixDiscovery, userID.String()))

	data, err := json.Marshal(settings)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

// DeleteFeedDiscoverySettings invalidates cached discovery settings for a user.
func (c *FeedCache) DeleteFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) error {
	if !c.available() {
		return nil
	}
	key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixDiscovery, userID.String()))
	return c.client.Del(ctx, key).Err()
}

func (c *FeedCache) discoverHomeKey(userID uuid.UUID, variant string) string {
	base := fmt.Sprintf("%s%s", keyPrefixDiscoverHome, userID.String())
	if variant != "" {
		base = fmt.Sprintf("%s:%s", base, variant)
	}
	return c.formatKey(base)
}

func (c *FeedCache) GetDiscoverHome(ctx context.Context, userID uuid.UUID, variant string) (*models.DiscoverHome, error) {
	if !c.available() {
		return nil, nil
	}
	key := c.discoverHomeKey(userID, variant)

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var home models.DiscoverHome
	if err := json.Unmarshal(data, &home); err != nil {
		return nil, err
	}
	return &home, nil
}

func (c *FeedCache) SetDiscoverHome(ctx context.Context, userID uuid.UUID, variant string, home *models.DiscoverHome, ttl time.Duration) error {
	if !c.available() {
		return nil
	}
	key := c.discoverHomeKey(userID, variant)

	data, err := json.Marshal(home)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

func (c *FeedCache) DeleteDiscoverHome(ctx context.Context, userID uuid.UUID) error {
	if !c.available() {
		return nil
	}
	pattern := c.formatKey(fmt.Sprintf("%s%s:*", keyPrefixDiscoverHome, userID.String()))
	return c.scanDelete(ctx, pattern)
}

func (c *FeedCache) discoverSectionKey(userID uuid.UUID, variant string) string {
	base := fmt.Sprintf("%s%s", keyPrefixDiscoverSection, userID.String())
	if variant != "" {
		base = fmt.Sprintf("%s:%s", base, variant)
	}
	return c.formatKey(base)
}

func (c *FeedCache) GetDiscoverSection(ctx context.Context, userID uuid.UUID, variant string) (*models.DiscoverSectionPage, error) {
	if !c.available() {
		return nil, nil
	}
	key := c.discoverSectionKey(userID, variant)

	data, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	var page models.DiscoverSectionPage
	if err := json.Unmarshal(data, &page); err != nil {
		return nil, err
	}
	return &page, nil
}

func (c *FeedCache) SetDiscoverSection(ctx context.Context, userID uuid.UUID, variant string, page *models.DiscoverSectionPage, ttl time.Duration) error {
	if !c.available() {
		return nil
	}
	key := c.discoverSectionKey(userID, variant)

	data, err := json.Marshal(page)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, key, data, ttl).Err()
}

func (c *FeedCache) DeleteDiscoverSection(ctx context.Context, userID uuid.UUID) error {
	if !c.available() {
		return nil
	}
	pattern := c.formatKey(fmt.Sprintf("%s%s:*", keyPrefixDiscoverSection, userID.String()))
	return c.scanDelete(ctx, pattern)
}

// Content score cache methods

// GetContentScores retrieves cached content scores.
func (c *FeedCache) GetContentScores(ctx context.Context, contentIDs []uuid.UUID) (map[uuid.UUID]*models.ContentScore, []uuid.UUID, error) {
	if len(contentIDs) == 0 {
		return make(map[uuid.UUID]*models.ContentScore), nil, nil
	}
	if !c.available() {
		return make(map[uuid.UUID]*models.ContentScore), append([]uuid.UUID(nil), contentIDs...), nil
	}

	pipe := c.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(contentIDs))

	for i, id := range contentIDs {
		key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixContentScore, id.String()))
		cmds[i] = pipe.Get(ctx, key)
	}

	_, err := pipe.Exec(ctx)
	if err != nil && err != redis.Nil {
		// Some keys may not exist, continue processing
	}

	scores := make(map[uuid.UUID]*models.ContentScore)
	var missing []uuid.UUID

	for i, cmd := range cmds {
		data, err := cmd.Bytes()
		if err != nil {
			if err == redis.Nil {
				missing = append(missing, contentIDs[i])
				continue
			}
			continue
		}

		var score models.ContentScore
		if err := json.Unmarshal(data, &score); err != nil {
			missing = append(missing, contentIDs[i])
			continue
		}
		scores[contentIDs[i]] = &score
	}

	return scores, missing, nil
}

// SetContentScores caches multiple content scores.
func (c *FeedCache) SetContentScores(ctx context.Context, scores map[uuid.UUID]*models.ContentScore, ttl time.Duration) error {
	if len(scores) == 0 {
		return nil
	}
	if !c.available() {
		return nil
	}

	pipe := c.client.Pipeline()

	for id, score := range scores {
		key := c.formatKey(fmt.Sprintf("%s%s", keyPrefixContentScore, id.String()))
		data, err := json.Marshal(score)
		if err != nil {
			continue
		}
		pipe.Set(ctx, key, data, ttl)
	}

	_, err := pipe.Exec(ctx)
	return err
}

// Seen content (using HyperLogLog for efficiency)

// AddSeenContent adds a content item to the user's seen set.
func (c *FeedCache) AddSeenContent(ctx context.Context, userID, contentID uuid.UUID) error {
	if !c.available() {
		return nil
	}
	key := c.formatKey(fmt.Sprintf("seen:%s", userID.String()))
	return c.client.PFAdd(ctx, key, contentID.String()).Err()
}

// GetSeenCount returns approximate count of seen content items.
func (c *FeedCache) GetSeenCount(ctx context.Context, userID uuid.UUID) (int64, error) {
	if !c.available() {
		return 0, nil
	}
	key := c.formatKey(fmt.Sprintf("seen:%s", userID.String()))
	return c.client.PFCount(ctx, key).Result()
}

// Session tracking

// SetFeedSession stores session data
func (c *FeedCache) SetFeedSession(ctx context.Context, sessionID string, data map[string]interface{}, ttl time.Duration) error {
	if !c.available() {
		return nil
	}
	key := c.formatKey(fmt.Sprintf("session:%s", sessionID))
	jsonData, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, key, jsonData, ttl).Err()
}

// GetFeedSession retrieves session data
func (c *FeedCache) GetFeedSession(ctx context.Context, sessionID string) (map[string]interface{}, error) {
	if !c.available() {
		return nil, nil
	}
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
