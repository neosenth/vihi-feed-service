package userclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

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
