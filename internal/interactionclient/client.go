package interactionclient

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	"github.com/google/uuid"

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
