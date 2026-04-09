package cache

import (
	"context"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
)

func TestFeedCacheGracefullyHandlesNilRedisClient(t *testing.T) {
	cache := NewFeedCache(nil, "feed-service")
	ctx := context.Background()
	userID := uuid.New()

	if _, err := cache.GetFeed(ctx, userID, "for_you", "variant"); err != nil {
		t.Fatalf("GetFeed returned error: %v", err)
	}
	if err := cache.SetFeed(ctx, userID, "for_you", "variant", []models.FeedContent{{ContentID: "content-1"}}, time.Minute); err != nil {
		t.Fatalf("SetFeed returned error: %v", err)
	}
	if err := cache.InvalidateFeed(ctx, userID, "for_you", "variant"); err != nil {
		t.Fatalf("InvalidateFeed returned error: %v", err)
	}
	scores, missing, err := cache.GetContentScores(ctx, []uuid.UUID{uuid.New()})
	if err != nil {
		t.Fatalf("GetContentScores returned error: %v", err)
	}
	if len(scores) != 0 {
		t.Fatalf("expected no cached scores, got %d", len(scores))
	}
	if len(missing) != 1 {
		t.Fatalf("expected 1 missing score, got %d", len(missing))
	}
	if _, err := cache.GetSeenCount(ctx, userID); err != nil {
		t.Fatalf("GetSeenCount returned error: %v", err)
	}
}
