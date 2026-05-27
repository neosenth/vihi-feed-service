package service

import (
	"context"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
)

func TestFillDiscoverVideosSection_FallsBackToRecommendedCandidates(t *testing.T) {
	ctx := context.Background()
	viewerID := uuid.New()
	now := time.Date(2026, 5, 27, 12, 0, 0, 0, time.UTC)
	svc := &FeedService{
		config: &config.FeedSettings{
			RecencyWeight: 1,
		},
	}
	candidates := []models.FeedContent{
		discoverTestMediaCandidate("content-1", now),
		discoverTestMediaCandidate("content-2", now.Add(-time.Minute)),
		discoverTestMediaCandidate("content-3", now.Add(-2*time.Minute)),
	}
	seen := make(map[string]struct{})

	recommended, _ := svc.buildRecommendedDiscoverSection(
		ctx,
		viewerID,
		candidates,
		seen,
		nil,
		discoverRecommendedLimit,
	)
	if len(recommended.FeedItems) != len(candidates) {
		t.Fatalf("expected recommended to consume all candidates, got %d", len(recommended.FeedItems))
	}

	videos, _ := svc.buildVideosDiscoverSection(
		ctx,
		viewerID,
		candidates,
		seen,
		nil,
		discoverVideosLimit,
	)
	if len(videos.FeedItems) != 0 {
		t.Fatalf("expected unseen videos to be empty before fallback, got %d", len(videos.FeedItems))
	}

	videos = svc.fillDiscoverVideosSection(
		ctx,
		viewerID,
		videos,
		candidates,
		nil,
		discoverVideosLimit,
	)
	if len(videos.FeedItems) != len(candidates) {
		t.Fatalf("expected fallback videos to reuse discover media candidates, got %d", len(videos.FeedItems))
	}
	for _, item := range videos.FeedItems {
		if _, ok := seen[item.ContentID]; !ok {
			t.Fatalf("expected fallback item %q to come from recommended candidates", item.ContentID)
		}
	}
}

func discoverTestMediaCandidate(contentID string, createdAt time.Time) models.FeedContent {
	return models.FeedContent{
		HeroMediaAssetID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("media:"+contentID)),
		ContentID:        contentID,
		ContentType:      "video_post",
		CreatedAt:        createdAt,
		FeedReason: &models.FeedReason{
			Scores: map[string]float64{},
		},
	}
}
