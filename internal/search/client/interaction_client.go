package client

import (
	"context"
	"fmt"
	"time"

	"connectrpc.com/connect"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	interactionv1 "git.xsenth.com/neosenth/vihi-gen-go/interaction/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/interaction/v1/interactionv1connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/middleware"
)

// InteractionClient handles communication with the Interaction Service
type InteractionClient struct {
	client         interactionv1connect.InteractionServiceClient
	internalClient interactionv1connect.InternalInteractionServiceClient
	config         InteractionClientConfig
	serviceName    string // Name of this service for service-to-service calls
}

// InteractionClientConfig holds configuration for the interaction client
type InteractionClientConfig struct {
	BaseURL     string
	Timeout     time.Duration
	ServiceName string // Name of this service
}

// UserEngagementProfile represents user engagement data for personalization
type UserEngagementProfile struct {
	PreferredHashtags  []string
	PreferredSounds    []string
	PreferredCreators  []string
	ContentPreferences []ContentPreference
}

// ContentPreference represents a content category preference
type ContentPreference struct {
	Category      string
	AffinityScore float64
}

// NewInteractionClient creates a new Interaction Service client.
// Uses HTTP/2 (h2c) for consistency with other internal gRPC/Connect clients.
func NewInteractionClient(cfg InteractionClientConfig) *InteractionClient {
	httpClient := newHTTP2Client(cfg.Timeout)

	client := interactionv1connect.NewInteractionServiceClient(
		httpClient,
		cfg.BaseURL,
		connect.WithGRPC(),
	)
	internalClient := interactionv1connect.NewInternalInteractionServiceClient(
		httpClient,
		cfg.BaseURL,
		connect.WithGRPC(),
	)

	return &InteractionClient{
		client:         client,
		internalClient: internalClient,
		config:         cfg,
		serviceName:    cfg.ServiceName,
	}
}

// GetUserEngagementProfile retrieves user engagement profile for personalization (internal endpoint)
func (c *InteractionClient) GetUserEngagementProfile(ctx context.Context, userID string) (*UserEngagementProfile, error) {
	req := connect.NewRequest(&interactionv1.GetUserEngagementProfileRequest{
		UserId: userID,
	})

	// Add service header for internal endpoint access
	req.Header().Set("X-Service-Name", c.serviceName)

	resp, err := c.internalClient.GetUserEngagementProfile(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get user engagement profile: %w", err)
	}

	contentPrefs := make([]ContentPreference, 0, len(resp.Msg.ContentPreferences))
	for _, cp := range resp.Msg.ContentPreferences {
		contentPrefs = append(contentPrefs, ContentPreference{
			Category:      cp.Category,
			AffinityScore: float64(cp.AffinityScore), // Convert float32 to float64
		})
	}

	profile := &UserEngagementProfile{
		PreferredHashtags:  resp.Msg.PreferredHashtags,
		PreferredSounds:    resp.Msg.PreferredSounds,
		PreferredCreators:  resp.Msg.PreferredCreators,
		ContentPreferences: contentPrefs,
	}

	return profile, nil
}

// GetUserLikedContentIDs retrieves content IDs that the user has liked.
// Forwards gateway auth headers when caller is authenticated so interaction-service accepts the request.
func (c *InteractionClient) GetUserLikedContentIDs(ctx context.Context, userID string, limit int) ([]string, error) {
	req := connect.NewRequest(&interactionv1.GetUserLikedContentRequest{
		UserId: userID,
		Pagination: &commonv1.PaginationRequest{
			Page:     1,
			PageSize: int32(limit),
		},
	})

	if uid := middleware.GetUserIDFromContext(ctx); uid != "" {
		req.Header().Set(middleware.HeaderUserID, uid)
		req.Header().Set(middleware.HeaderAuthenticated, "true")
	}

	resp, err := c.client.GetUserLikedContent(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get user likes: %w", err)
	}

	contentIDs := make([]string, 0, len(resp.Msg.Contents))
	for _, item := range resp.Msg.Contents {
		contentIDs = append(contentIDs, item.ContentId)
	}

	return contentIDs, nil
}

// GetUserBookmarkedContentIDs retrieves content IDs that the user has bookmarked.
// Interaction-service resolves user from context only; we must forward gateway auth headers.
func (c *InteractionClient) GetUserBookmarkedContentIDs(ctx context.Context, userID string, limit int) ([]string, error) {
	req := connect.NewRequest(&interactionv1.GetUserBookmarksRequest{
		Pagination: &commonv1.PaginationRequest{
			Page:     1,
			PageSize: int32(limit),
		},
	})

	if uid := middleware.GetUserIDFromContext(ctx); uid != "" {
		req.Header().Set(middleware.HeaderUserID, uid)
		req.Header().Set(middleware.HeaderAuthenticated, "true")
	}

	resp, err := c.client.GetUserBookmarks(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get user bookmarks: %w", err)
	}

	contentIDs := make([]string, 0, len(resp.Msg.Contents))
	for _, item := range resp.Msg.Contents {
		contentIDs = append(contentIDs, item.ContentId)
	}

	return contentIDs, nil
}

// BatchGetContentInteractionStates retrieves interaction states for multiple content items (internal endpoint).
func (c *InteractionClient) BatchGetContentInteractionStates(ctx context.Context, userID string, contentIDs []string) (map[string]*ContentInteractionState, error) {
	if len(contentIDs) == 0 {
		return make(map[string]*ContentInteractionState), nil
	}

	req := connect.NewRequest(&interactionv1.BatchGetContentInteractionStatesRequest{
		ContentIds: contentIDs,
	})

	// Add service header and target user for internal endpoint (interaction internal handler requires X-Target-User-ID)
	req.Header().Set("X-Service-Name", c.serviceName)
	req.Header().Set("X-Target-User-ID", userID)

	resp, err := c.internalClient.BatchGetContentInteractionStates(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to get content interaction states: %w", err)
	}

	states := make(map[string]*ContentInteractionState, len(resp.Msg.States))
	for contentID, state := range resp.Msg.States {
		states[contentID] = &ContentInteractionState{
			IsLiked:      state.IsLiked,
			IsBookmarked: state.IsBookmarked,
		}
	}

	return states, nil
}

// ContentInteractionState represents per-user interaction state for a content item.
type ContentInteractionState struct {
	IsLiked      bool
	IsBookmarked bool
}
