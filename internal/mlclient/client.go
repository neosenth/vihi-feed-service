package mlclient

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
)

// Client is the client for the Feed ML service
type Client struct {
	client feedv1connect.FeedMLServiceClient
}

// NewClient creates a new Feed ML client
func NewClient(cfg *config.FeedMLConfig) *Client {
	if !cfg.Enabled {
		return nil
	}

	client := feedv1connect.NewFeedMLServiceClient(
		http.DefaultClient,
		cfg.Addr(),
		connect.WithGRPC(), // Use gRPC protocol
	)

	return &Client{
		client: client,
	}
}

// GetRecommendations calls the ML service to get video recommendations
func (c *Client) GetRecommendations(ctx context.Context, userID string, limit int32, feedType string, excludeVideoIDs []string) ([]*feedv1.ScoredVideo, error) {
	if c == nil {
		return nil, nil // Fallback gracefully if disabled
	}

	req := connect.NewRequest(&feedv1.GetRecommendationsRequest{
		UserId:          userID,
		Limit:           limit,
		FeedType:        decodeFeedType(feedType),
		ExcludeVideoIds: excludeVideoIDs,
	})

	resp, err := c.client.GetRecommendations(ctx, req)
	if err != nil {
		return nil, err
	}

	return resp.Msg.Videos, nil
}

func decodeFeedType(ft string) feedv1.FeedType {
	switch ft {
	case "fyp":
		return feedv1.FeedType_FEED_TYPE_FOR_YOU
	default:
		return feedv1.FeedType_FEED_TYPE_UNSPECIFIED
	}
}
