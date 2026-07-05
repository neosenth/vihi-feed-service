package service

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// maxAutocompleteQueryLength caps query length for Redis keys and prefix iteration
const maxAutocompleteQueryLength = 200
const searchAnalyticsVersion = "v2"

// AutocompleteService handles autocomplete search suggestions
type AutocompleteService struct {
	redis  *redis.Client
	prefix string
}

type PopularSearch struct {
	Query    string
	UseCount int64
}

// NewAutocompleteService creates a new autocomplete service
func NewAutocompleteService(redisClient *redis.Client, keyPrefix string) *AutocompleteService {
	return &AutocompleteService{
		redis:  redisClient,
		prefix: keyPrefix,
	}
}

// GetSuggestions returns autocomplete suggestions for a query prefix
func (s *AutocompleteService) GetSuggestions(ctx context.Context, query string, limit int) ([]string, error) {
	if s.redis == nil {
		return []string{}, nil // Return empty if Redis not available
	}

	if limit <= 0 {
		limit = 10
	}
	if limit > 50 {
		limit = 50
	}

	query = strings.TrimSpace(strings.ToLower(query))
	if len(query) == 0 {
		return []string{}, nil
	}
	if len(query) > maxAutocompleteQueryLength {
		query = query[:maxAutocompleteQueryLength]
	}

	// Use Redis sorted sets for autocomplete
	// Key format: search-service:autocomplete:{prefix}
	key := fmt.Sprintf("%s:autocomplete:%s", s.prefix, query)

	// Get suggestions using ZRANGE (sorted by score, descending)
	// We use ZREVRANGE to get most popular first
	suggestions, err := s.redis.ZRevRange(ctx, key, 0, int64(limit-1)).Result()
	if err != nil {
		slog.Warn("autocomplete GetSuggestions degraded", "error", err, "query_prefix", query)
		return []string{}, nil
	}

	// If no exact prefix match, try fuzzy matching with common prefixes
	if len(suggestions) == 0 && len(query) >= 2 {
		// Try shorter prefixes for fuzzy matching
		for i := len(query) - 1; i >= 2 && len(suggestions) < limit; i-- {
			prefix := query[:i]
			fuzzyKey := fmt.Sprintf("%s:autocomplete:%s", s.prefix, prefix)
			fuzzySuggestions, err := s.redis.ZRevRange(ctx, fuzzyKey, 0, int64(limit-1)).Result()
			if err == nil && len(fuzzySuggestions) > 0 {
				// Filter to only include suggestions that start with the full query
				for _, sug := range fuzzySuggestions {
					if strings.HasPrefix(strings.ToLower(sug), query) && len(suggestions) < limit {
						// Check if not already in suggestions
						found := false
						for _, existing := range suggestions {
							if existing == sug {
								found = true
								break
							}
						}
						if !found {
							suggestions = append(suggestions, sug)
						}
					}
				}
			}
		}
	}

	return suggestions, nil
}

// RecordSearch records a search query for autocomplete and analytics
func (s *AutocompleteService) RecordSearch(ctx context.Context, query string) error {
	if s.redis == nil {
		return nil // Silently fail if Redis not available
	}

	query = strings.TrimSpace(strings.ToLower(query))
	if len(query) < 2 {
		return nil // Don't record very short queries
	}
	if len(query) > maxAutocompleteQueryLength {
		query = query[:maxAutocompleteQueryLength]
	}

	now := time.Now().Unix()

	// Use pipeline to batch Redis calls
	pipe := s.redis.Pipeline()

	// Record in autocomplete sorted sets for each prefix
	for i := 2; i <= len(query); i++ {
		prefix := query[:i]
		key := fmt.Sprintf("%s:autocomplete:%s", s.prefix, prefix)
		pipe.ZAdd(ctx, key, redis.Z{Score: float64(now), Member: query})
		pipe.ZRemRangeByRank(ctx, key, 0, -1001) // Keep top 1000 by score
		pipe.Expire(ctx, key, 30*24*time.Hour)
	}

	analyticsKey := s.searchAnalyticsKey()
	pipe.ZIncrBy(ctx, analyticsKey, 1, query)
	pipe.Expire(ctx, analyticsKey, 90*24*time.Hour)

	_, err := pipe.Exec(ctx)
	if err != nil {
		slog.Warn("autocomplete RecordSearch failed", "error", err, "query", query)
		return nil
	}
	return nil
}

// GetPopularSearches returns the most popular full search queries.
func (s *AutocompleteService) GetPopularSearches(ctx context.Context, limit int) ([]PopularSearch, error) {
	if s.redis == nil {
		return []PopularSearch{}, nil
	}

	if limit <= 0 {
		limit = 10
	}
	if limit > 500 {
		limit = 500
	}

	analyticsKey := s.searchAnalyticsKey()
	searches, err := s.redis.ZRevRangeWithScores(ctx, analyticsKey, 0, int64(limit-1)).Result()
	if err != nil {
		slog.Warn("autocomplete GetPopularSearches degraded", "error", err)
		return []PopularSearch{}, nil
	}

	result := make([]PopularSearch, 0, len(searches))
	for _, item := range searches {
		query, ok := item.Member.(string)
		if !ok {
			continue
		}
		query = strings.TrimSpace(query)
		if query == "" {
			continue
		}
		result = append(result, PopularSearch{
			Query:    query,
			UseCount: int64(item.Score),
		})
	}

	return result, nil
}

func (s *AutocompleteService) CountRecordedSearches(ctx context.Context) (int64, error) {
	if s.redis == nil {
		return 0, nil
	}

	analyticsKey := s.searchAnalyticsKey()
	total, err := s.redis.ZCard(ctx, analyticsKey).Result()
	if err != nil {
		slog.Warn("autocomplete CountRecordedSearches degraded", "error", err)
		return 0, nil
	}
	return total, nil
}

func (s *AutocompleteService) searchAnalyticsKey() string {
	return fmt.Sprintf("%s:analytics:searches:%s", s.prefix, searchAnalyticsVersion)
}
