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

type NotificationRecipientRequest struct {
	ContentID        string
	CreatorID        string
	Surface          feedv1.NotificationRankingSurface
	Limit            int32
	ExcludeUserIDs   []string
	CandidateUserIDs []string
	GigLatitude      float64
	GigLongitude     float64
	GigRadiusKm      int32
}

type NotificationRecipientResponse struct {
	Recipients           []*feedv1.ScoredNotificationRecipient
	ModelVersion         string
	UsedFallbackFeatures bool
	ItemNotIngested      bool
	CandidateCount       int32
	ThresholdDrops       int32
}

// EnsureItemIngestedResponse reports whether a content item is present and
// rankable in the ML feature store (used to close the publish->ingest race).
type EnsureItemIngestedResponse struct {
	Ingested   bool
	IsRankable bool
}

// Client is the client for the Feed ML service
type Client struct {
	client              feedv1connect.FeedMLServiceClient
	timeout             time.Duration
	notificationTimeout time.Duration
}

// NewClient creates a new Feed ML client
func NewClient(cfg *config.FeedMLConfig) *Client {
	if !cfg.Enabled {
		return nil
	}

	// No hard http.Client timeout: each call applies its own context deadline
	// (tight `timeout` for real-time feed serving, larger `notificationTimeout`
	// for the heavy async notification-recipient ranking path).
	client := feedv1connect.NewFeedMLServiceClient(
		&http.Client{},
		cfg.Addr(),
		connect.WithGRPC(), // Use gRPC protocol
	)

	notificationTimeout := cfg.NotificationTimeout
	if notificationTimeout <= 0 {
		notificationTimeout = 4 * time.Second
	}

	return &Client{
		client:              client,
		timeout:             cfg.Timeout,
		notificationTimeout: notificationTimeout,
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

// RankNotificationRecipients calls the ML service to get personalized recipients for one content item.
func (c *Client) RankNotificationRecipients(ctx context.Context, request NotificationRecipientRequest) (*NotificationRecipientResponse, error) {
	if c == nil {
		return nil, nil
	}
	if c.notificationTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.notificationTimeout)
		defer cancel()
	}

	req := connect.NewRequest(&feedv1.RankNotificationRecipientsRequest{
		ContentId:        request.ContentID,
		CreatorId:        request.CreatorID,
		Surface:          request.Surface,
		Limit:            request.Limit,
		ExcludeUserIds:   request.ExcludeUserIDs,
		CandidateUserIds: request.CandidateUserIDs,
		GigLatitude:      request.GigLatitude,
		GigLongitude:     request.GigLongitude,
		GigRadiusKm:      request.GigRadiusKm,
	})

	resp, err := c.client.RankNotificationRecipients(ctx, req)
	if err != nil {
		return nil, err
	}

	return &NotificationRecipientResponse{
		Recipients:           resp.Msg.GetRecipients(),
		ModelVersion:         resp.Msg.GetModelVersion(),
		UsedFallbackFeatures: resp.Msg.GetUsedFallbackFeatures(),
		ItemNotIngested:      resp.Msg.GetItemNotIngested(),
		CandidateCount:       resp.Msg.GetCandidateCount(),
		ThresholdDrops:       resp.Msg.GetThresholdDrops(),
	}, nil
}

// EnsureItemIngested asks the ML service to (idempotently) hydrate a content
// item into its feature store and reports whether it is rankable. Called before
// ranking notification recipients to eliminate the publish->ingest race.
func (c *Client) EnsureItemIngested(ctx context.Context, contentID, creatorID string) (*EnsureItemIngestedResponse, error) {
	if c == nil {
		return nil, nil
	}
	if c.notificationTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.notificationTimeout)
		defer cancel()
	}

	resp, err := c.client.EnsureItemIngested(ctx, connect.NewRequest(&feedv1.EnsureItemIngestedRequest{
		ContentId: contentID,
		CreatorId: creatorID,
	}))
	if err != nil {
		return nil, err
	}

	return &EnsureItemIngestedResponse{
		Ingested:   resp.Msg.GetIngested(),
		IsRankable: resp.Msg.GetIsRankable(),
	}, nil
}
