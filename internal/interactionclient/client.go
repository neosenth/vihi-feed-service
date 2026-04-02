package interactionclient

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	interactionv1 "git.xsenth.com/neosenth/vihi-gen-go/interaction/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/interaction/v1/interactionv1connect"
)

const serviceNameHeader = "X-Service-Name"
const targetUserIDHeader = "X-Target-User-ID"

// Client calls the interaction service for content interaction state and engagement counters.
type Client struct {
	internalClient interactionv1connect.InternalInteractionServiceClient
	publicClient   interactionv1connect.InteractionServiceClient
}

// NewClient creates a client that calls the interaction service at baseURL.
// Use with INTERACTION_SERVICE_URL (e.g. http://localhost:8083).
func NewClient(baseURL string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	internalClient := interactionv1connect.NewInternalInteractionServiceClient(httpClient, baseURL)
	publicClient := interactionv1connect.NewInteractionServiceClient(httpClient, baseURL)
	return &Client{
		internalClient: internalClient,
		publicClient:   publicClient,
	}
}

// BatchGetContentInteractionStates returns is_liked and is_bookmarked per content item for the given user.
// Sets X-Service-Name and X-Target-User-ID headers for the internal endpoint.
func (c *Client) BatchGetContentInteractionStates(ctx context.Context, userID uuid.UUID, contentIDs []string) (map[string]InteractionState, error) {
	if len(contentIDs) == 0 {
		return nil, nil
	}

	req := connect.NewRequest(&interactionv1.BatchGetContentInteractionStatesRequest{
		ContentIds: contentIDs,
	})
	req.Header().Set(serviceNameHeader, "feed-service")
	req.Header().Set(targetUserIDHeader, userID.String())

	resp, err := c.internalClient.BatchGetContentInteractionStates(ctx, req)
	if err != nil {
		return nil, err
	}

	result := make(map[string]InteractionState, len(resp.Msg.States))
	for idStr, state := range resp.Msg.States {
		result[idStr] = InteractionState{
			IsLiked:            state.IsLiked,
			IsBookmarked:       state.IsBookmarked,
			IsFollowingCreator: state.IsFollowingCreator,
			IsCommented:        state.IsCommented,
		}
	}
	return result, nil
}

// InteractionState holds per-content interaction state for the current user.
type InteractionState struct {
	IsLiked            bool
	IsBookmarked       bool
	IsFollowingCreator bool
	IsCommented        bool
}

// EngagementStats represents aggregate per-content counters from interaction service.
type EngagementStats struct {
	ViewCount     int64
	LikeCount     int64
	CommentCount  int64
	ShareCount    int64
	BookmarkCount int64
}

// GetContentEngagementStats fetches aggregate counters for a content item from interaction source-of-truth.
func (c *Client) GetContentEngagementStats(ctx context.Context, contentID string) (*EngagementStats, error) {
	req := connect.NewRequest(&interactionv1.GetContentEngagementStatsRequest{
		ContentId: contentID,
	})
	resp, err := c.publicClient.GetContentEngagementStats(ctx, req)
	if err != nil {
		return nil, err
	}
	return &EngagementStats{
		ViewCount:     resp.Msg.GetViewCount(),
		LikeCount:     resp.Msg.GetLikeCount(),
		CommentCount:  resp.Msg.GetCommentCount(),
		ShareCount:    resp.Msg.GetShareCount(),
		BookmarkCount: resp.Msg.GetBookmarkCount(),
	}, nil
}

// BatchGetContentEngagementStats fetches aggregate counters for multiple content
// items from the interaction source-of-truth via the internal API.
func (c *Client) BatchGetContentEngagementStats(ctx context.Context, contentIDs []string) (map[string]*EngagementStats, error) {
	if len(contentIDs) == 0 {
		return make(map[string]*EngagementStats), nil
	}

	req := connect.NewRequest(&interactionv1.BatchGetContentEngagementStatsRequest{
		ContentIds: contentIDs,
	})
	req.Header().Set(serviceNameHeader, "feed-service")

	resp, err := c.internalClient.BatchGetContentEngagementStats(ctx, req)
	if err != nil {
		return nil, err
	}

	result := make(map[string]*EngagementStats, len(resp.Msg.GetStats()))
	for contentID, stats := range resp.Msg.GetStats() {
		if stats == nil {
			continue
		}
		result[contentID] = &EngagementStats{
			ViewCount:     stats.GetViewCount(),
			LikeCount:     stats.GetLikeCount(),
			CommentCount:  stats.GetCommentCount(),
			ShareCount:    stats.GetShareCount(),
			BookmarkCount: stats.GetBookmarkCount(),
		}
	}
	return result, nil
}

// BookmarkedContentItem holds content_id and bookmarked_at for GetUserBookmarks.
type BookmarkedContentItem struct {
	ContentID    string
	BookmarkedAt int64
}

// GetUserBookmarks fetches bookmarks for a user (internal). Called for GetBookmarkFeed.
func (c *Client) GetUserBookmarks(ctx context.Context, userID uuid.UUID, collectionID *uuid.UUID, page, pageSize int) ([]BookmarkedContentItem, int64, error) {
	req := &interactionv1.GetUserBookmarksInternalRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(page),
			PageSize: int32(pageSize),
		},
	}
	if collectionID != nil {
		req.CollectionId = collectionID.String()
	}
	connectReq := connect.NewRequest(req)
	connectReq.Header().Set(serviceNameHeader, "feed-service")

	resp, err := c.internalClient.GetUserBookmarks(ctx, connectReq)
	if err != nil {
		return nil, 0, err
	}
	if resp.Msg == nil {
		return nil, 0, nil
	}
	items := make([]BookmarkedContentItem, 0, len(resp.Msg.Contents))
	for _, v := range resp.Msg.Contents {
		if v.ContentId == "" {
			continue
		}
		items = append(items, BookmarkedContentItem{
			ContentID:    v.ContentId,
			BookmarkedAt: v.BookmarkedAt,
		})
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	return items, total, nil
}
