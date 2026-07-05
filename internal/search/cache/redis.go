package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	localeutil "git.xsenth.com/neosenth/vihi-feed-service/internal/locale"

	"github.com/redis/go-redis/v9"

	searchv1 "git.xsenth.com/neosenth/vihi-gen-go/search/v1"
)

// RedisCache provides Redis-based caching for search results
type RedisCache struct {
	client *redis.Client
	prefix string
}

// NewRedisCache creates a new Redis cache
func NewRedisCache(client *redis.Client, prefix string) *RedisCache {
	return &RedisCache{
		client: client,
		prefix: prefix,
	}
}

// GetSearchResults retrieves cached search results
func (c *RedisCache) GetSearchResults(ctx context.Context, query string, types []searchv1.SearchType, includeAllTypeSummary bool, locale string) (*searchv1.SearchResponse, error) {
	if c.client == nil {
		return nil, fmt.Errorf("redis client not initialized")
	}

	key := c.getSearchKey(query, types, includeAllTypeSummary, locale)
	data, err := c.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, nil // Cache miss
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get from cache: %w", err)
	}

	var response searchv1.SearchResponse
	if err := json.Unmarshal([]byte(data), &response); err != nil {
		return nil, fmt.Errorf("failed to unmarshal cached response: %w", err)
	}

	return &response, nil
}

// SetSearchResults caches search results
func (c *RedisCache) SetSearchResults(ctx context.Context, query string, types []searchv1.SearchType, includeAllTypeSummary bool, locale string, response *searchv1.SearchResponse, ttl time.Duration) error {
	if c.client == nil {
		return nil // Cache disabled
	}

	key := c.getSearchKey(query, types, includeAllTypeSummary, locale)
	data, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("failed to marshal response: %w", err)
	}

	if err := c.client.Set(ctx, key, data, ttl).Err(); err != nil {
		return fmt.Errorf("failed to set cache: %w", err)
	}

	return nil
}

// InvalidateSearchResults invalidates cached search results for a query
func (c *RedisCache) InvalidateSearchResults(ctx context.Context, query string) error {
	if c.client == nil {
		return nil
	}

	// Invalidate all type combinations for this query
	patterns := []string{
		c.getSearchKey(query, nil, false, ""),
		c.getSearchKey(query, nil, true, ""),
		c.getSearchKey(query, []searchv1.SearchType{searchv1.SearchType_SEARCH_TYPE_USERS}, false, ""),
		c.getSearchKey(query, []searchv1.SearchType{searchv1.SearchType_SEARCH_TYPE_USERS}, true, ""),
		c.getSearchKey(query, []searchv1.SearchType{searchv1.SearchType_SEARCH_TYPE_CONTENT}, false, ""),
		c.getSearchKey(query, []searchv1.SearchType{searchv1.SearchType_SEARCH_TYPE_CONTENT}, true, ""),
		c.getSearchKey(query, []searchv1.SearchType{searchv1.SearchType_SEARCH_TYPE_HASHTAGS}, false, ""),
		c.getSearchKey(query, []searchv1.SearchType{searchv1.SearchType_SEARCH_TYPE_HASHTAGS}, true, ""),
	}

	for _, pattern := range patterns {
		if err := c.client.Del(ctx, pattern).Err(); err != nil {
			// Log but don't fail
			fmt.Printf("Warning: failed to invalidate cache key %s: %v\n", pattern, err)
		}
	}

	return nil
}

// getSearchKey generates a cache key for a search query
func (c *RedisCache) getSearchKey(query string, types []searchv1.SearchType, includeAllTypeSummary bool, locale string) string {
	typeStr := "all"
	if len(types) > 0 {
		typeStr = ""
		for i, t := range types {
			if i > 0 {
				typeStr += ","
			}
			typeStr += t.String()
		}
	}
	summaryScope := "requested"
	if includeAllTypeSummary {
		summaryScope = "all-summary"
	}
	locale = localeutil.Normalize(locale, "")
	if locale == "" {
		locale = "default"
	}
	return fmt.Sprintf("%s:search:%s:%s:%s:%s", c.prefix, query, typeStr, summaryScope, locale)
}
