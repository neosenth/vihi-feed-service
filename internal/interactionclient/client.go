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

// Client calls the internal interaction service (e.g. BatchGetVideoInteractionStates).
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

// BatchGetVideoInteractionStates returns is_liked and is_bookmarked per video for the given user.
// Sets X-Service-Name and X-Target-User-ID headers for the internal endpoint.
func (c *Client) BatchGetVideoInteractionStates(ctx context.Context, userID uuid.UUID, videoIDs []uuid.UUID) (map[uuid.UUID]InteractionState, error) {
	if len(videoIDs) == 0 {
		return nil, nil
	}

	ids := make([]string, len(videoIDs))
	for i, id := range videoIDs {
		ids[i] = id.String()
	}

	req := connect.NewRequest(&interactionv1.BatchGetVideoInteractionStatesRequest{
		VideoIds: ids,
	})
	req.Header().Set(serviceNameHeader, "feed-service")
	req.Header().Set(targetUserIDHeader, userID.String())

	resp, err := c.internalClient.BatchGetVideoInteractionStates(ctx, req)
	if err != nil {
		return nil, err
	}

	result := make(map[uuid.UUID]InteractionState, len(resp.Msg.States))
	for idStr, state := range resp.Msg.States {
		id, err := uuid.Parse(idStr)
		if err != nil {
			continue
		}
		result[id] = InteractionState{
			IsLiked:            state.IsLiked,
			IsBookmarked:       state.IsBookmarked,
			IsFollowingCreator: state.IsFollowingCreator,
			IsCommented:        state.IsCommented,
		}
	}
	return result, nil
}

// InteractionState holds per-video interaction state for the current user.
type InteractionState struct {
	IsLiked            bool
	IsBookmarked       bool
	IsFollowingCreator bool
	IsCommented        bool
}

// EngagementStats represents aggregate per-video counters from interaction service.
type EngagementStats struct {
	ViewCount     int64
	LikeCount     int64
	CommentCount  int64
	ShareCount    int64
	BookmarkCount int64
}

// GetVideoEngagementStats fetches aggregate counters for a video from interaction source-of-truth.
func (c *Client) GetVideoEngagementStats(ctx context.Context, videoID uuid.UUID) (*EngagementStats, error) {
	req := connect.NewRequest(&interactionv1.GetVideoEngagementStatsRequest{
		VideoId: videoID.String(),
	})
	resp, err := c.publicClient.GetVideoEngagementStats(ctx, req)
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

// BookmarkedVideoItem holds video_id and bookmarked_at for GetUserBookmarks.
type BookmarkedVideoItem struct {
	VideoID      uuid.UUID
	BookmarkedAt int64
}

// GetUserBookmarks fetches bookmarks for a user (internal). Called for GetBookmarkFeed.
func (c *Client) GetUserBookmarks(ctx context.Context, userID uuid.UUID, collectionID *uuid.UUID, page, pageSize int) ([]BookmarkedVideoItem, int64, error) {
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
	items := make([]BookmarkedVideoItem, 0, len(resp.Msg.Videos))
	for _, v := range resp.Msg.Videos {
		vid, err := uuid.Parse(v.VideoId)
		if err != nil {
			continue
		}
		items = append(items, BookmarkedVideoItem{
			VideoID:      vid,
			BookmarkedAt: v.BookmarkedAt,
		})
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	return items, total, nil
}
