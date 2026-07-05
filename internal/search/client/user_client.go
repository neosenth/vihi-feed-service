package client

import (
	"context"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/user/v1/userv1connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/middleware"
)

// UserClient handles communication with the User Service
type UserClient struct {
	client userv1connect.UserServiceClient
	config UserClientConfig
}

// UserClientConfig holds configuration for the user client
type UserClientConfig struct {
	BaseURL string
	Timeout time.Duration
}

// UserSearchResult represents a user search result
type UserSearchResult struct {
	ID            uuid.UUID
	Username      string
	AvatarURL     *string
	Bio           *string
	FirstName     *string
	LastName      *string
	FollowerCount int64 // This would need to come from a follow service or be added to user service
}

// NewUserClient creates a new User Service client
func NewUserClient(cfg UserClientConfig) *UserClient {
	httpClient := newHTTP2Client(cfg.Timeout)

	client := userv1connect.NewUserServiceClient(
		httpClient,
		cfg.BaseURL,
		connect.WithGRPC(),
	)

	return &UserClient{
		client: client,
		config: cfg,
	}
}

// SearchUsers searches for users by query.
// Forwards gateway auth headers (X-User-ID, X-Authenticated) to user-service when the
// caller is authenticated, so user-service can enforce auth and apply block filtering.
func (c *UserClient) SearchUsers(ctx context.Context, query string, limit, offset int) ([]*UserSearchResult, int64, error) {
	req := connect.NewRequest(&userv1.SearchUsersRequest{
		Query: query,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32((offset / limit) + 1),
			PageSize: int32(limit),
		},
	})

	// Forward gateway auth headers so user-service accepts the call (it treats SearchUsers as protected)
	if userID := middleware.GetUserIDFromContext(ctx); userID != "" {
		req.Header().Set(middleware.HeaderUserID, userID)
		req.Header().Set(middleware.HeaderAuthenticated, "true")
	}

	resp, err := c.client.SearchUsers(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to search users: %w", err)
	}

	results := make([]*UserSearchResult, 0, len(resp.Msg.Users))
	for _, user := range resp.Msg.Users {
		userID, err := uuid.Parse(user.Id)
		if err != nil {
			continue
		}

		var avatarURL *string
		if user.AvatarUrl != "" {
			avatarURL = &user.AvatarUrl
		}

		var bio *string
		if user.Bio != "" {
			bio = &user.Bio
		}

		var firstName *string
		if user.FirstName != "" {
			firstName = &user.FirstName
		}

		var lastName *string
		if user.LastName != "" {
			lastName = &user.LastName
		}

		results = append(results, &UserSearchResult{
			ID:            userID,
			Username:      user.Username,
			AvatarURL:     avatarURL,
			Bio:           bio,
			FirstName:     firstName,
			LastName:      lastName,
			FollowerCount: user.FollowerCount,
		})
	}

	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}

	return results, total, nil
}
