package service

import (
	"context"
	"testing"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/mlclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"github.com/google/uuid"
)

type fakeMLRecommendationsClient struct {
	requests              []mlclient.RecommendationRequest
	notificationRequests  []mlclient.NotificationRecipientRequest
	responses             []*mlclient.RecommendationResponse
	notificationResponses []*mlclient.NotificationRecipientResponse
	ensureResponses       []*mlclient.EnsureItemIngestedResponse
	ensureErr             error
	err                   error
}

func (f *fakeMLRecommendationsClient) GetRecommendations(_ context.Context, request mlclient.RecommendationRequest) (*mlclient.RecommendationResponse, error) {
	f.requests = append(f.requests, request)
	if f.err != nil {
		return nil, f.err
	}
	if len(f.responses) == 0 {
		return &mlclient.RecommendationResponse{}, nil
	}
	resp := f.responses[0]
	f.responses = f.responses[1:]
	return resp, nil
}

func (f *fakeMLRecommendationsClient) RankNotificationRecipients(_ context.Context, request mlclient.NotificationRecipientRequest) (*mlclient.NotificationRecipientResponse, error) {
	f.notificationRequests = append(f.notificationRequests, request)
	if f.err != nil {
		return nil, f.err
	}
	if len(f.notificationResponses) == 0 {
		return &mlclient.NotificationRecipientResponse{}, nil
	}
	resp := f.notificationResponses[0]
	f.notificationResponses = f.notificationResponses[1:]
	return resp, nil
}

func (f *fakeMLRecommendationsClient) EnsureItemIngested(_ context.Context, contentID, creatorID string) (*mlclient.EnsureItemIngestedResponse, error) {
	if f.ensureErr != nil {
		return nil, f.ensureErr
	}
	if len(f.ensureResponses) == 0 {
		// Default: item present and rankable so recipient-ranking tests proceed.
		return &mlclient.EnsureItemIngestedResponse{Ingested: false, IsRankable: true}, nil
	}
	resp := f.ensureResponses[0]
	f.ensureResponses = f.ensureResponses[1:]
	return resp, nil
}

func TestRerankCandidatesWithMLSendsRequestContextAndReordersCandidates(t *testing.T) {
	fakeML := &fakeMLRecommendationsClient{
		responses: []*mlclient.RecommendationResponse{
			{
				ModelVersion: "phase7-v1",
				Contents: []*feedv1.ScoredContent{
					{ContentId: "content-2", Score: 0.9},
					{ContentId: "content-1", Score: 0.8},
				},
			},
		},
	}
	svc := &FeedService{
		mlClient: fakeML,
		mlConfig: &config.FeedMLConfig{
			Enabled:                     true,
			ModelVersion:                "phase7-v1",
			EnableFYPRerank:             true,
			RolloutPercentFYP:           100,
			CohortSalt:                  "test-salt",
			FallbackCacheTTL:            30,
			DebugScoreBreakdownSampling: 1,
		},
	}

	candidates := []models.FeedContent{
		{ContentID: "content-1", CreatorID: uuid.New(), FeedReason: &models.FeedReason{Scores: map[string]float64{}}},
		{ContentID: "content-2", CreatorID: uuid.New(), FeedReason: &models.FeedReason{Scores: map[string]float64{}}},
	}
	viewerLoc := &models.Location{Latitude: 28.6139, Longitude: 77.2090}
	settings := models.FeedDiscoverySettings{ShowOnlyNearbyGigs: true, GigRadiusKm: 25}

	outcome := svc.rerankCandidatesWithML(
		context.Background(),
		uuid.MustParse("2f15d8e1-1fdd-4c85-8bd3-8ee7b6cdf2f6"),
		feedv1.RankingSurface_RANKING_SURFACE_FOR_YOU_MIXED,
		feedv1.FeedType_FEED_TYPE_FOR_YOU,
		candidates,
		settings,
		viewerLoc,
		300,
		applyForYouDiversity,
	)

	if outcome.Err != nil {
		t.Fatalf("unexpected rerank error: %v", outcome.Err)
	}
	if got := len(fakeML.requests); got != 1 {
		t.Fatalf("expected 1 ML request, got %d", got)
	}
	req := fakeML.requests[0]
	if req.Surface != feedv1.RankingSurface_RANKING_SURFACE_FOR_YOU_MIXED {
		t.Fatalf("unexpected surface: %v", req.Surface)
	}
	if req.FeedType != feedv1.FeedType_FEED_TYPE_FOR_YOU {
		t.Fatalf("unexpected feed type: %v", req.FeedType)
	}
	if req.ViewerLocation == nil || req.ViewerLocation.Latitude != viewerLoc.Latitude || req.ViewerLocation.Longitude != viewerLoc.Longitude {
		t.Fatalf("viewer location not forwarded: %#v", req.ViewerLocation)
	}
	if req.DiscoveryPolicy == nil || !req.DiscoveryPolicy.ShowOnlyNearbyGigs || req.DiscoveryPolicy.GigRadiusKm != 25 {
		t.Fatalf("discovery policy not forwarded: %#v", req.DiscoveryPolicy)
	}
	if len(req.CandidateContentIDs) != 2 || req.CandidateContentIDs[0] != "content-1" || req.CandidateContentIDs[1] != "content-2" {
		t.Fatalf("unexpected candidate ids: %#v", req.CandidateContentIDs)
	}
	if req.RequestID == "" {
		t.Fatal("expected request id to be populated")
	}
	if outcome.Ranker != "ml:phase7-v1" {
		t.Fatalf("unexpected ranker: %s", outcome.Ranker)
	}
	if len(outcome.Items) != 2 || outcome.Items[0].ContentID != "content-2" || outcome.Items[1].ContentID != "content-1" {
		t.Fatalf("unexpected reranked order: %#v", outcome.Items)
	}
}

func TestRerankCandidatesWithMLDisabledFallsBackWithoutCallingML(t *testing.T) {
	fakeML := &fakeMLRecommendationsClient{}
	svc := &FeedService{
		mlClient: fakeML,
		mlConfig: &config.FeedMLConfig{
			Enabled:              false,
			ModelVersion:         "phase7-v1",
			RolloutPercentSearch: 0,
			FallbackCacheTTL:     30,
		},
	}

	outcome := svc.rerankCandidatesWithML(
		context.Background(),
		uuid.New(),
		feedv1.RankingSurface_RANKING_SURFACE_SEARCH_CONTENT,
		feedv1.FeedType_FEED_TYPE_UNSPECIFIED,
		[]models.FeedContent{{ContentID: "content-1"}},
		models.FeedDiscoverySettings{},
		nil,
		100,
		applyContentIDDedupOnly,
	)

	if outcome.Ranker != "deterministic" {
		t.Fatalf("expected deterministic ranker, got %s", outcome.Ranker)
	}
	if len(fakeML.requests) != 0 {
		t.Fatalf("expected no ML calls, got %d", len(fakeML.requests))
	}
}
