package service

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	localeutil "git.xsenth.com/neosenth/vihi-feed-service/internal/locale"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/aggregator"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/cache"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/client"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/errutil"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/middleware"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/observability"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	searchv1 "git.xsenth.com/neosenth/vihi-gen-go/search/v1"
)

// SearchService handles unified search across users, content, and hashtags.
// When feedClient is set, content and hashtag results come from FeedService (FeedItem-shaped).
type SearchService struct {
	userClient   *client.UserClient
	feedClient   *client.FeedClient
	aggregator   *aggregator.ResultAggregator
	cache        *cache.RedisCache
	autocomplete *AutocompleteService
	fuzzyMatcher *FuzzyMatcher
	personalizer *Personalizer
	config       *config.Config
}

const (
	searchSummaryOnlyLimit   = 1
	searchHashtagWindowLimit = 100
)

type searchSummaryTotals struct {
	users    int64
	contents int64
	hashtags int64
}

// NewSearchService creates a new search service.
// Pass a non-nil feedClient to use FeedService for content/hashtag results.
func NewSearchService(
	userClient *client.UserClient,
	feedClient *client.FeedClient,
	aggregator *aggregator.ResultAggregator,
	cache *cache.RedisCache,
	autocomplete *AutocompleteService,
	fuzzyMatcher *FuzzyMatcher,
	personalizer *Personalizer,
	cfg *config.Config,
) *SearchService {
	return &SearchService{
		userClient:   userClient,
		feedClient:   feedClient,
		aggregator:   aggregator,
		cache:        cache,
		autocomplete: autocomplete,
		fuzzyMatcher: fuzzyMatcher,
		personalizer: personalizer,
		config:       cfg,
	}
}

// Search performs unified search across all entity types
func (s *SearchService) Search(
	ctx context.Context,
	req *searchv1.SearchRequest,
) (*searchv1.SearchResponse, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordRequest("search", outcome, time.Since(startedAt))
	}()
	// Validate query
	query := req.Query
	if len(query) == 0 {
		outcome = "invalid"
		return nil, errutil.ErrSearchQueryEmpty
	}
	if len(query) > s.config.Service.MaxQueryLength {
		outcome = "invalid"
		return nil, errutil.ErrSearchQueryTooLong
	}

	// Normalize query
	query = normalizeQuery(query)

	// Apply fuzzy matching if enabled (handle typos)
	if s.fuzzyMatcher != nil {
		query = s.fuzzyMatcher.CorrectQuery(query)
	}

	// Record intentional searches for autocomplete and analytics (async, don't block).
	// Suggestion/typeahead callers can opt out so they do not pollute popular-search analytics.
	if s.autocomplete != nil && !req.GetSkipAnalytics() {
		go func() {
			recordCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = s.autocomplete.RecordSearch(recordCtx, query)
		}()
	}

	types := req.Types
	includeAllTypeSummary := req.IncludeAllTypeSummary
	locale := localeutil.Normalize(req.GetLocaleContext().GetLocale(), localeutil.Default)

	// Check cache if enabled; skip cache for authenticated users so personalization is always applied
	if s.config.Cache.Enabled && s.cache != nil && middleware.GetUserIDFromContext(ctx) == "" {
		if cached, err := s.cache.GetSearchResults(ctx, query, types, includeAllTypeSummary, locale); err == nil && cached != nil {
			return cached, nil
		}
	}

	// Calculate pagination
	pageSize := int(s.config.Service.DefaultPageSize)
	if req.Pagination != nil && req.Pagination.PageSize > 0 {
		pageSize = int(req.Pagination.PageSize)
		if pageSize > s.config.Service.MaxPageSize {
			pageSize = s.config.Service.MaxPageSize
		}
	}

	page := 1
	if req.Pagination != nil && req.Pagination.Page > 0 {
		page = int(req.Pagination.Page)
	}
	var response *searchv1.SearchResponse
	requestedType, hasSingleRequestedType := singleRequestedType(types)
	if hasSingleRequestedType {
		response = s.searchSingleType(
			ctx,
			query,
			requestedType,
			page,
			pageSize,
			includeAllTypeSummary,
			locale,
		)
	} else {
		response = s.searchMultiType(
			ctx,
			query,
			types,
			page,
			pageSize,
			includeAllTypeSummary,
			locale,
		)
	}

	// Cache results if enabled (do not cache for authenticated users; do not cache empty results)
	if s.config.Cache.Enabled &&
		s.cache != nil &&
		middleware.GetUserIDFromContext(ctx) == "" &&
		response.GetPagination().GetTotalItems() > 0 {
		if err := s.cache.SetSearchResults(
			ctx,
			query,
			types,
			includeAllTypeSummary,
			locale,
			response,
			s.cacheTTLForTypes(types),
		); err != nil {
			slog.Warn("failed to cache search results", "error", err, "query", query)
		}
	}

	return response, nil
}

func (s *SearchService) searchSingleType(
	ctx context.Context,
	query string,
	requestedType searchv1.SearchType,
	page, pageSize int,
	includeAllTypeSummary bool,
	locale string,
) *searchv1.SearchResponse {
	offset := (page - 1) * pageSize
	summary := searchSummaryTotals{}

	var requestedResults []*searchv1.SearchResult
	var requestedTotal int64
	var paginationTotal int64

	var wg sync.WaitGroup
	var userResults []*client.UserSearchResult
	var contentResults []*client.ContentSearchResult
	var hashtagResults []*client.HashtagSearchResult
	var userErr, contentErr, hashtagErr error

	loadUserTotals := includeAllTypeSummary || requestedType == searchv1.SearchType_SEARCH_TYPE_USERS
	loadContentTotals := includeAllTypeSummary || requestedType == searchv1.SearchType_SEARCH_TYPE_CONTENT
	loadHashtagTotals := includeAllTypeSummary || requestedType == searchv1.SearchType_SEARCH_TYPE_HASHTAGS

	if loadUserTotals && s.userClient != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			limit := searchSummaryOnlyLimit
			fetchOffset := 0
			if requestedType == searchv1.SearchType_SEARCH_TYPE_USERS {
				limit = pageSize
				fetchOffset = offset
			}
			var total int64
			userResults, total, userErr = s.userClient.SearchUsers(
				ctx,
				query,
				limit,
				fetchOffset,
			)
			summary.users = total
		}()
	}

	if loadContentTotals {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.feedClient == nil {
				contentResults = []*client.ContentSearchResult{}
				return
			}

			start := time.Now()
			limit := searchSummaryOnlyLimit
			fetchOffset := 0
			if requestedType == searchv1.SearchType_SEARCH_TYPE_CONTENT {
				limit = pageSize
				fetchOffset = offset
			}
			var total int64
			contentResults, total, contentErr = s.feedClient.SearchContent(
				ctx,
				query,
				limit,
				fetchOffset,
				locale,
			)
			summary.contents = total
			if contentErr != nil {
				observability.RecordContentDelegation("error", time.Since(start))
			} else {
				observability.RecordContentDelegation("success", time.Since(start))
			}
		}()
	}

	if loadHashtagTotals {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.feedClient == nil {
				hashtagResults = []*client.HashtagSearchResult{}
				return
			}

			limit := searchSummaryOnlyLimit
			if requestedType == searchv1.SearchType_SEARCH_TYPE_HASHTAGS {
				limit = minInt(searchHashtagWindowLimit, offset+pageSize)
			}
			var total int64
			hashtagResults, total, hashtagErr = s.feedClient.SearchHashtags(
				ctx,
				query,
				limit,
			)
			summary.hashtags = total
		}()
	}

	wg.Wait()

	if userErr != nil {
		slog.Warn("user search upstream failed", "error", userErr, "query", query)
		userResults = []*client.UserSearchResult{}
		summary.users = 0
	}
	if contentErr != nil {
		slog.Warn("content search upstream failed", "error", contentErr, "query", query)
		contentResults = []*client.ContentSearchResult{}
		summary.contents = 0
	}
	if hashtagErr != nil {
		slog.Warn("hashtag search upstream failed", "error", hashtagErr, "query", query)
		hashtagResults = []*client.HashtagSearchResult{}
		summary.hashtags = 0
	}

	switch requestedType {
	case searchv1.SearchType_SEARCH_TYPE_USERS:
		requestedResults = s.aggregator.AggregateAndRank(
			query,
			userResults,
			nil,
			nil,
		)
		requestedTotal = summary.users
		paginationTotal = requestedTotal
	case searchv1.SearchType_SEARCH_TYPE_CONTENT:
		requestedResults = s.aggregator.AggregateAndRank(
			query,
			nil,
			contentResults,
			nil,
		)
		requestedTotal = summary.contents
		paginationTotal = requestedTotal
	case searchv1.SearchType_SEARCH_TYPE_HASHTAGS:
		pageHashtags := paginateHashtagWindow(hashtagResults, offset, pageSize)
		requestedResults = s.aggregator.AggregateAndRank(
			query,
			nil,
			nil,
			pageHashtags,
		)
		requestedTotal = summary.hashtags
		paginationTotal = minInt64(summary.hashtags, searchHashtagWindowLimit)
	default:
		requestedResults = []*searchv1.SearchResult{}
	}

	if !includeAllTypeSummary {
		summary = onlyRequestedSummary(requestedType, requestedTotal)
	}

	hasNext := int64(offset+len(requestedResults)) < paginationTotal
	return buildSearchResponse(
		requestedResults,
		summary,
		page,
		pageSize,
		paginationTotal,
		hasNext,
	)
}

func (s *SearchService) searchMultiType(
	ctx context.Context,
	query string,
	types []searchv1.SearchType,
	page, pageSize int,
	includeAllTypeSummary bool,
	locale string,
) *searchv1.SearchResponse {
	searchUsersRequested := len(types) == 0 || containsType(types, searchv1.SearchType_SEARCH_TYPE_USERS)
	searchContentRequested := len(types) == 0 || containsType(types, searchv1.SearchType_SEARCH_TYPE_CONTENT)
	searchHashtagsRequested := len(types) == 0 || containsType(types, searchv1.SearchType_SEARCH_TYPE_HASHTAGS)

	loadUserTotals := searchUsersRequested || includeAllTypeSummary
	loadContentTotals := searchContentRequested || includeAllTypeSummary
	loadHashtagTotals := searchHashtagsRequested || includeAllTypeSummary
	limitPerService := pageSize * 2

	var wg sync.WaitGroup
	var userResults []*client.UserSearchResult
	var contentResults []*client.ContentSearchResult
	var hashtagResults []*client.HashtagSearchResult
	var summary searchSummaryTotals
	var userErr, contentErr, hashtagErr error

	if loadUserTotals && s.userClient != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			limit := searchSummaryOnlyLimit
			if searchUsersRequested {
				limit = limitPerService
			}
			var total int64
			userResults, total, userErr = s.userClient.SearchUsers(ctx, query, limit, 0)
			summary.users = total
		}()
	}

	if loadContentTotals {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.feedClient == nil {
				contentResults = []*client.ContentSearchResult{}
				return
			}

			start := time.Now()
			limit := searchSummaryOnlyLimit
			if searchContentRequested {
				limit = limitPerService
			}
			var total int64
			contentResults, total, contentErr = s.feedClient.SearchContent(ctx, query, limit, 0, locale)
			summary.contents = total
			if contentErr != nil {
				observability.RecordContentDelegation("error", time.Since(start))
			} else {
				observability.RecordContentDelegation("success", time.Since(start))
			}
		}()
	}

	if loadHashtagTotals {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.feedClient == nil {
				hashtagResults = []*client.HashtagSearchResult{}
				return
			}

			limit := searchSummaryOnlyLimit
			if searchHashtagsRequested {
				limit = limitPerService
			}
			var total int64
			hashtagResults, total, hashtagErr = s.feedClient.SearchHashtags(ctx, query, limit)
			summary.hashtags = total
		}()
	}

	wg.Wait()

	if userErr != nil {
		slog.Warn("user search upstream failed", "error", userErr, "query", query)
		userResults = []*client.UserSearchResult{}
		summary.users = 0
	}
	if contentErr != nil {
		slog.Warn("content search upstream failed", "error", contentErr, "query", query)
		contentResults = []*client.ContentSearchResult{}
		summary.contents = 0
	}
	if hashtagErr != nil {
		slog.Warn("hashtag search upstream failed", "error", hashtagErr, "query", query)
		hashtagResults = []*client.HashtagSearchResult{}
		summary.hashtags = 0
	}

	if !searchUsersRequested {
		userResults = nil
		if !includeAllTypeSummary {
			summary.users = 0
		}
	}
	if !searchContentRequested {
		contentResults = nil
		if !includeAllTypeSummary {
			summary.contents = 0
		}
	}
	if !searchHashtagsRequested {
		hashtagResults = nil
		if !includeAllTypeSummary {
			summary.hashtags = 0
		}
	}

	allResults := s.aggregator.AggregateAndRank(
		query,
		userResults,
		contentResults,
		hashtagResults,
	)

	if s.personalizer != nil {
		if userIDStr := middleware.GetUserIDFromContext(ctx); userIDStr != "" {
			allResults = s.personalizer.PersonalizeResults(ctx, userIDStr, allResults, query)
		}
	}

	offset := (page - 1) * pageSize
	start := minInt(offset, len(allResults))
	end := minInt(offset+pageSize, len(allResults))
	paginatedResults := []*searchv1.SearchResult{}
	if start < end {
		paginatedResults = allResults[start:end]
	}

	if !includeAllTypeSummary {
		summary = requestedSummaryOnly(
			searchUsersRequested,
			searchContentRequested,
			searchHashtagsRequested,
			summary,
		)
	}

	return buildSearchResponse(
		paginatedResults,
		summary,
		page,
		pageSize,
		int64(len(allResults)),
		end < len(allResults),
	)
}

func (s *SearchService) cacheTTLForTypes(types []searchv1.SearchType) time.Duration {
	if len(types) == 1 {
		switch types[0] {
		case searchv1.SearchType_SEARCH_TYPE_CONTENT:
			return s.config.Cache.VideoTTL
		case searchv1.SearchType_SEARCH_TYPE_HASHTAGS:
			return s.config.Cache.HashtagTTL
		}
	}
	if containsType(types, searchv1.SearchType_SEARCH_TYPE_CONTENT) {
		return s.config.Cache.VideoTTL
	}
	if containsType(types, searchv1.SearchType_SEARCH_TYPE_HASHTAGS) {
		return s.config.Cache.HashtagTTL
	}
	return s.config.Cache.UserTTL
}

func buildSearchResponse(
	results []*searchv1.SearchResult,
	summary searchSummaryTotals,
	page, pageSize int,
	totalItems int64,
	hasNext bool,
) *searchv1.SearchResponse {
	totalSummary := summary.users + summary.contents + summary.hashtags
	totalPages := int32(0)
	if pageSize > 0 && totalItems > 0 {
		totalPages = int32((totalItems + int64(pageSize) - 1) / int64(pageSize))
	}
	return &searchv1.SearchResponse{
		Results: results,
		Summary: &searchv1.SearchSummary{
			TotalUsers:    summary.users,
			TotalContents: summary.contents,
			TotalHashtags: summary.hashtags,
			TotalResults:  totalSummary,
		},
		Pagination: &commonv1.PaginationResponse{
			Page:        int32(page),
			PageSize:    int32(pageSize),
			TotalItems:  totalItems,
			TotalPages:  totalPages,
			HasNext:     hasNext,
			HasPrevious: page > 1,
		},
	}
}

func singleRequestedType(types []searchv1.SearchType) (searchv1.SearchType, bool) {
	if len(types) != 1 {
		return searchv1.SearchType_SEARCH_TYPE_UNSPECIFIED, false
	}
	requestedType := types[0]
	if requestedType == searchv1.SearchType_SEARCH_TYPE_UNSPECIFIED {
		return searchv1.SearchType_SEARCH_TYPE_UNSPECIFIED, false
	}
	return requestedType, true
}

func onlyRequestedSummary(
	requestedType searchv1.SearchType,
	requestedTotal int64,
) searchSummaryTotals {
	switch requestedType {
	case searchv1.SearchType_SEARCH_TYPE_USERS:
		return searchSummaryTotals{users: requestedTotal}
	case searchv1.SearchType_SEARCH_TYPE_CONTENT:
		return searchSummaryTotals{contents: requestedTotal}
	case searchv1.SearchType_SEARCH_TYPE_HASHTAGS:
		return searchSummaryTotals{hashtags: requestedTotal}
	default:
		return searchSummaryTotals{}
	}
}

func requestedSummaryOnly(
	includeUsers, includeContents, includeHashtags bool,
	summary searchSummaryTotals,
) searchSummaryTotals {
	if !includeUsers {
		summary.users = 0
	}
	if !includeContents {
		summary.contents = 0
	}
	if !includeHashtags {
		summary.hashtags = 0
	}
	return summary
}

func paginateHashtagWindow(
	results []*client.HashtagSearchResult,
	offset, pageSize int,
) []*client.HashtagSearchResult {
	if offset < 0 {
		offset = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	start := minInt(offset, len(results))
	end := minInt(offset+pageSize, len(results))
	if start >= end {
		return []*client.HashtagSearchResult{}
	}
	return results[start:end]
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func minInt64(a int64, b int) int64 {
	if a < int64(b) {
		return a
	}
	return int64(b)
}

// SearchAutocomplete provides autocomplete suggestions
func (s *SearchService) SearchAutocomplete(
	ctx context.Context,
	req *searchv1.SearchAutocompleteRequest,
) (*searchv1.SearchAutocompleteResponse, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordRequest("autocomplete", outcome, time.Since(startedAt))
	}()
	query := req.Query
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 10
	}
	if limit > 500 {
		limit = 500
	}

	if s.autocomplete == nil {
		outcome = "degraded"
		return &searchv1.SearchAutocompleteResponse{
			Suggestions: []string{},
		}, nil
	}

	suggestions, err := s.autocomplete.GetSuggestions(ctx, query, limit)
	if err != nil {
		outcome = "error"
		slog.Warn("autocomplete failed", "error", err, "query", query)
		return &searchv1.SearchAutocompleteResponse{
			Suggestions: []string{},
		}, nil
	}

	return &searchv1.SearchAutocompleteResponse{
		Suggestions: suggestions,
	}, nil
}

// GetPopularSearches returns the most popular full search terms from analytics.
func (s *SearchService) GetPopularSearches(
	ctx context.Context,
	req *searchv1.GetPopularSearchesRequest,
) (*searchv1.GetPopularSearchesResponse, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordRequest("popular_searches", outcome, time.Since(startedAt))
	}()

	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 10
	}
	if limit > 50 {
		limit = 50
	}

	if s.autocomplete == nil {
		outcome = "degraded"
		return &searchv1.GetPopularSearchesResponse{
			Searches: []*searchv1.PopularSearchSummary{},
		}, nil
	}

	total, err := s.autocomplete.CountRecordedSearches(ctx)
	if err != nil {
		outcome = "error"
		slog.Warn("popular searches total failed", "error", err)
		return &searchv1.GetPopularSearchesResponse{
			Searches: []*searchv1.PopularSearchSummary{},
		}, nil
	}

	searches, err := s.autocomplete.GetPopularSearches(ctx, limit)
	if err != nil {
		outcome = "error"
		slog.Warn("popular searches failed", "error", err)
		return &searchv1.GetPopularSearchesResponse{
			Searches: []*searchv1.PopularSearchSummary{},
			Total:    total,
		}, nil
	}

	result := make([]*searchv1.PopularSearchSummary, 0, len(searches))
	for _, item := range searches {
		query := strings.TrimSpace(item.Query)
		if query == "" {
			continue
		}
		result = append(result, &searchv1.PopularSearchSummary{
			Query:    query,
			UseCount: item.UseCount,
		})
	}

	return &searchv1.GetPopularSearchesResponse{
		Searches: result,
		Total:    total,
	}, nil
}

// Helper functions

func normalizeQuery(query string) string {
	// Trim whitespace
	query = strings.TrimSpace(query)
	// Remove multiple spaces
	query = strings.Join(strings.Fields(query), " ")
	return query
}

func containsType(types []searchv1.SearchType, target searchv1.SearchType) bool {
	for _, t := range types {
		if t == target {
			return true
		}
	}
	return false
}
