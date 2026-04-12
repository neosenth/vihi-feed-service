package userclient

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/user/v1/userv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

// Client calls InternalUserService (service-to-service only).
type Client struct {
	client  userv1connect.InternalUserServiceClient
	timeout time.Duration
}

type FollowRelationship struct {
	UserID        uuid.UUID
	IsFollowing   bool
	FollowsViewer bool
}

// NewClient creates a client for InternalUserService at baseURL.
func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := userv1connect.NewInternalUserServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

// GetFollowing returns user IDs that the given user is following (for following feed).
// Uses X-Service-Name for internal auth; no gateway auth forwarding.
func (c *Client) GetFollowing(ctx context.Context, userID uuid.UUID, limit, offset int) ([]uuid.UUID, int64, error) {
	if limit <= 0 {
		limit = 500
	}
	if limit > 1000 {
		limit = 1000
	}
	page := int32(offset/limit + 1)
	pageSize := int32(limit)
	req := connect.NewRequest(&userv1.GetFollowingRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     page,
			PageSize: pageSize,
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetFollowing(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalUserService GetFollowing: %w", err)
	}
	ids := make([]uuid.UUID, 0, len(resp.Msg.Following))
	for _, u := range resp.Msg.Following {
		if u == nil || u.Id == "" {
			continue
		}
		id, err := uuid.Parse(u.Id)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	if total == 0 {
		total = int64(len(ids))
	}
	return ids, total, nil
}

func (c *Client) BatchGetFollowRelationships(ctx context.Context, viewerID uuid.UUID, targetIDs []uuid.UUID) (map[uuid.UUID]FollowRelationship, error) {
	result := make(map[uuid.UUID]FollowRelationship, len(targetIDs))
	if viewerID == uuid.Nil || len(targetIDs) == 0 {
		return result, nil
	}
	ids := make([]string, 0, len(targetIDs))
	seen := make(map[string]bool, len(targetIDs))
	for _, id := range targetIDs {
		if id == uuid.Nil {
			continue
		}
		key := id.String()
		if seen[key] {
			continue
		}
		seen[key] = true
		ids = append(ids, key)
		result[id] = FollowRelationship{UserID: id}
	}
	if len(ids) == 0 {
		return result, nil
	}
	req := connect.NewRequest(&userv1.BatchGetFollowRelationshipsRequest{
		ViewerId:      viewerID.String(),
		TargetUserIds: ids,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetFollowRelationships(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalUserService BatchGetFollowRelationships: %w", err)
	}
	for _, entry := range resp.Msg.GetRelationships() {
		if entry == nil || entry.GetUserId() == "" {
			continue
		}
		id, parseErr := uuid.Parse(entry.GetUserId())
		if parseErr != nil {
			continue
		}
		result[id] = FollowRelationship{
			UserID:        id,
			IsFollowing:   entry.GetIsFollowing(),
			FollowsViewer: entry.GetFollowsViewer(),
		}
	}
	return result, nil
}

func (c *Client) GetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) (*models.FeedDiscoverySettings, error) {
	if userID == uuid.Nil {
		return nil, nil
	}
	req := connect.NewRequest(&userv1.InternalGetFeedDiscoverySettingsRequest{
		UserId: userID.String(),
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetFeedDiscoverySettings(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalUserService GetFeedDiscoverySettings: %w", err)
	}
	settings := resp.Msg.GetSettings()
	if settings == nil {
		return &models.FeedDiscoverySettings{}, nil
	}
	return &models.FeedDiscoverySettings{
		ShowOnlyNearbyGigs: settings.GetShowOnlyNearbyGigs(),
		GigRadiusKm:        settings.GetGigRadiusKm(),
	}, nil
}

// GetUsersBatch returns creator summaries for the given user IDs (for feed enrichment).
// Uses InternalUserService.GetUsersBatch; maps PublicUser to CreatorSummary.
func (c *Client) GetUsersBatch(ctx context.Context, userIDs []uuid.UUID) (map[uuid.UUID]*models.CreatorSummary, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(userIDs))
	seen := make(map[string]bool)
	for _, id := range userIDs {
		s := id.String()
		if !seen[s] {
			seen[s] = true
			ids = append(ids, s)
		}
	}
	if len(ids) > 100 {
		ids = ids[:100]
	}
	req := connect.NewRequest(&userv1.GetUsersBatchRequest{Ids: ids})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetUsersBatch(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalUserService GetUsersBatch: %w", err)
	}
	out := make(map[uuid.UUID]*models.CreatorSummary, len(resp.Msg.Users))
	for _, u := range resp.Msg.Users {
		if u == nil || u.Id == "" {
			continue
		}
		id, err := uuid.Parse(u.Id)
		if err != nil {
			continue
		}
		displayName := strings.TrimSpace(u.FirstName + " " + u.LastName)
		if displayName == "" {
			displayName = u.Username
		}
		out[id] = &models.CreatorSummary{
			ID:          id,
			Username:    u.Username,
			DisplayName: displayName,
			AvatarURL:   u.AvatarUrl,
		}
	}
	return out, nil
}

func (c *Client) GetBlockedUserIDs(ctx context.Context, requesterID uuid.UUID, targetIDs []uuid.UUID) (map[uuid.UUID]bool, error) {
	if requesterID == uuid.Nil || len(targetIDs) == 0 {
		return map[uuid.UUID]bool{}, nil
	}
	ids := make([]string, 0, len(targetIDs))
	seen := make(map[string]bool)
	for _, id := range targetIDs {
		if id == uuid.Nil || id == requesterID {
			continue
		}
		s := id.String()
		if seen[s] {
			continue
		}
		seen[s] = true
		ids = append(ids, s)
	}
	if len(ids) == 0 {
		return map[uuid.UUID]bool{}, nil
	}
	req := connect.NewRequest(&userv1.BatchGetBlockStatusesRequest{
		RequesterId:   requesterID.String(),
		TargetUserIds: ids,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetBlockStatuses(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalUserService BatchGetBlockStatuses: %w", err)
	}
	out := make(map[uuid.UUID]bool, len(resp.Msg.GetEntries()))
	for _, entry := range resp.Msg.GetEntries() {
		if entry == nil || entry.GetTargetUserId() == "" || !entry.GetBlocked() {
			continue
		}
		id, parseErr := uuid.Parse(entry.GetTargetUserId())
		if parseErr != nil {
			continue
		}
		out[id] = true
	}
	return out, nil
}
