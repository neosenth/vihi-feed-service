package mlclient

import (
	"context"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
)

type RecommendationRequest struct {
	UserID                string
	Limit                 int32
	ExcludeContentIDs     []string
	FeedType              feedv1.FeedType
	ViewerLocation        *feedv1.Location
	Surface               feedv1.RankingSurface
	DiscoveryPolicy       *feedv1.DiscoveryPolicyContext
	CandidateContentIDs   []string
	IncludeScoreBreakdown bool
	RequestID             string
}

type RecommendationResponse struct {
	Contents             []*feedv1.ScoredContent
	ModelVersion         string
	UsedFallbackFeatures bool
}

// Client is the client for the Feed ML service
type Client struct {
	client  feedv1connect.FeedMLServiceClient
	timeout time.Duration
}

// NewClient creates a new Feed ML client
func NewClient(cfg *config.FeedMLConfig) *Client {
	if !cfg.Enabled {
		return nil
	}

	client := feedv1connect.NewFeedMLServiceClient(
		&http.Client{Timeout: cfg.Timeout},
		cfg.Addr(),
		connect.WithGRPC(), // Use gRPC protocol
	)

	return &Client{
		client:  client,
		timeout: cfg.Timeout,
	}
}

// GetRecommendations calls the ML service to get content recommendations.
func (c *Client) GetRecommendations(ctx context.Context, request RecommendationRequest) (*RecommendationResponse, error) {
	if c == nil {
		return nil, nil
	}
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}

	req := connect.NewRequest(&feedv1.GetRecommendationsRequest{
		UserId:                request.UserID,
		Limit:                 request.Limit,
		ExcludeContentIds:     request.ExcludeContentIDs,
		FeedType:              request.FeedType,
		ViewerLocation:        request.ViewerLocation,
		Surface:               request.Surface,
		DiscoveryPolicy:       request.DiscoveryPolicy,
		CandidateContentIds:   request.CandidateContentIDs,
		IncludeScoreBreakdown: request.IncludeScoreBreakdown,
		RequestId:             request.RequestID,
	})

	resp, err := c.client.GetRecommendations(ctx, req)
	if err != nil {
		return nil, err
	}

	return &RecommendationResponse{
		Contents:             resp.Msg.GetContents(),
		ModelVersion:         resp.Msg.GetModelVersion(),
		UsedFallbackFeatures: resp.Msg.GetUsedFallbackFeatures(),
	}, nil
}
