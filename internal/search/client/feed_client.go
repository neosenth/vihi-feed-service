package client

import (
	"context"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/middleware"
)

const feedServiceNameHeader = "X-Service-Name"
const feedServiceName = "search-service"

// FeedClient calls feed.v1.FeedService for content and hashtag discovery (returns FeedItem-shaped data).
type FeedClient struct {
	client feedv1connect.FeedServiceClient
	config FeedClientConfig
}

// FeedClientConfig holds configuration for the feed client.
type FeedClientConfig struct {
	BaseURL string
	Timeout time.Duration
}

// NewFeedClient creates a new Feed Service client.
func NewFeedClient(cfg FeedClientConfig) *FeedClient {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	httpClient := newHTTP2Client(cfg.Timeout)
	client := feedv1connect.NewFeedServiceClient(httpClient, cfg.BaseURL, connect.WithGRPC())
	return &FeedClient{client: client, config: cfg}
}

// SearchContent calls FeedService.SearchContent and returns results as content search results.
func (c *FeedClient) SearchContent(ctx context.Context, query string, limit, offset int, locale string) ([]*ContentSearchResult, int64, error) {
	page := 1
	if limit > 0 {
		page = offset/limit + 1
	}
	req := connect.NewRequest(&feedv1.SearchContentRequest{
		Query: query,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(page),
			PageSize: int32(limit),
		},
		LocaleContext: &commonv1.LocaleContext{Locale: locale},
	})
	req.Header().Set(feedServiceNameHeader, feedServiceName)
	if uid := middleware.GetUserIDFromContext(ctx); uid != "" {
		req.Header().Set(middleware.HeaderUserID, uid)
		req.Header().Set(middleware.HeaderAuthenticated, "true")
	}

	resp, err := c.client.SearchContent(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("feed SearchContent: %w", err)
	}

	results := make([]*ContentSearchResult, 0, len(resp.Msg.Items))
	for _, item := range resp.Msg.Items {
		content, err := feedItemToSearchResult(item)
		if err != nil {
			continue
		}
		results = append(results, content)
	}

	total := resp.Msg.TotalCount
	if total == 0 {
		total = int64(len(results))
	}
	return results, total, nil
}

// SearchHashtags calls FeedService.SearchHashtags and returns results as HashtagSearchResult.
func (c *FeedClient) SearchHashtags(ctx context.Context, query string, limit int) ([]*HashtagSearchResult, int64, error) {
	if limit <= 0 {
		limit = 20
	}
	req := connect.NewRequest(&feedv1.SearchHashtagsRequest{
		Query: query,
		Limit: int32(limit),
	})
	req.Header().Set(feedServiceNameHeader, feedServiceName)
	if uid := middleware.GetUserIDFromContext(ctx); uid != "" {
		req.Header().Set(middleware.HeaderUserID, uid)
		req.Header().Set(middleware.HeaderAuthenticated, "true")
	}

	resp, err := c.client.SearchHashtags(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("feed SearchHashtags: %w", err)
	}

	results := make([]*HashtagSearchResult, 0, len(resp.Msg.Hashtags))
	for _, h := range resp.Msg.Hashtags {
		hs, err := hashtagSummaryToSearchResult(h)
		if err != nil {
			continue
		}
		results = append(results, hs)
	}
	total := resp.Msg.TotalCount
	if total == 0 {
		total = int64(len(results))
	}
	return results, total, nil
}

// feedItemToSearchResult maps flattened FeedItem to ContentSearchResult.
func feedItemToSearchResult(v *feedv1.FeedItem) (*ContentSearchResult, error) {
	if v == nil || v.ContentId == "" || v.HeroMediaAssetId == "" {
		return nil, fmt.Errorf("empty feed item")
	}
	heroMediaAssetID, err := uuid.Parse(v.HeroMediaAssetId)
	if err != nil {
		return nil, err
	}
	creatorID, err := uuid.Parse(v.CreatorId)
	if err != nil {
		return nil, err
	}
	var creatorUsername, creatorAvatarURL string
	if v.Creator != nil {
		creatorUsername = v.Creator.Username
		creatorAvatarURL = v.Creator.AvatarUrl
	}
	var publishedAt *time.Time
	if v.PublishedAt > 0 {
		t := time.Unix(v.PublishedAt, 0)
		publishedAt = &t
	}
	var thumbURL *string
	if v.ThumbnailUrl != nil && *v.ThumbnailUrl != "" {
		thumbURL = v.ThumbnailUrl
	}
	return &ContentSearchResult{
		ID:               heroMediaAssetID,
		ContentID:        v.ContentId,
		UserID:           creatorID,
		Body:             v.Body,
		ThumbnailURL:     thumbURL,
		ViewCount:        v.ViewCount,
		LikeCount:        v.LikeCount,
		CommentCount:     v.CommentCount,
		ShareCount:       v.ShareCount,
		BookmarkCount:    v.BookmarkCount,
		IsLiked:          v.IsLiked,
		IsBookmarked:     v.IsBookmarked,
		CreatorUsername:  creatorUsername,
		CreatorAvatarURL: &creatorAvatarURL,
		PublishedAt:      publishedAt,
		ContentType:      v.ContentType,
		VisibilityState:  v.VisibilityState,
		// distance_km is already privacy-gated by feed-service; pass through as-is.
		DistanceKm: v.GetDistanceKm(),
	}, nil
}

func hashtagSummaryToSearchResult(h *feedv1.HashtagSummary) (*HashtagSearchResult, error) {
	if h == nil || h.Id == "" {
		return nil, fmt.Errorf("empty hashtag summary")
	}
	id, err := uuid.Parse(h.Id)
	if err != nil {
		return nil, err
	}
	return &HashtagSearchResult{
		ID:       id,
		Name:     h.Name,
		UseCount: h.UseCount,
	}, nil
}
