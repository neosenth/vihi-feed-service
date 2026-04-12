package service

import (
	"context"
	"errors"
	"testing"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/userclient"
	"github.com/google/uuid"
)

type fakeBlockStatusResolver struct {
	blocked map[uuid.UUID]bool
	err     error
}

func (f *fakeBlockStatusResolver) GetUsersBatch(ctx context.Context, userIDs []uuid.UUID) (map[uuid.UUID]*models.CreatorSummary, error) {
	return map[uuid.UUID]*models.CreatorSummary{}, nil
}

func (f *fakeBlockStatusResolver) GetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) (*models.FeedDiscoverySettings, error) {
	return nil, nil
}

func (f *fakeBlockStatusResolver) GetFollowing(ctx context.Context, userID uuid.UUID, limit, offset int) ([]uuid.UUID, int64, error) {
	return []uuid.UUID{}, 0, nil
}

func (f *fakeBlockStatusResolver) BatchGetFollowRelationships(ctx context.Context, viewerID uuid.UUID, targetIDs []uuid.UUID) (map[uuid.UUID]userclient.FollowRelationship, error) {
	return map[uuid.UUID]userclient.FollowRelationship{}, nil
}

func (f *fakeBlockStatusResolver) GetBlockedUserIDs(ctx context.Context, requesterID uuid.UUID, targetIDs []uuid.UUID) (map[uuid.UUID]bool, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[uuid.UUID]bool, len(targetIDs))
	for _, targetID := range targetIDs {
		if f.blocked[targetID] {
			out[targetID] = true
		}
	}
	return out, nil
}

func TestFeedServiceFilterBlockedFeedContents_FiltersBlockedCreators(t *testing.T) {
	viewerID := uuid.New()
	blockedCreatorID := uuid.New()
	allowedCreatorID := uuid.New()
	svc := &FeedService{
		userClient: &fakeBlockStatusResolver{
			blocked: map[uuid.UUID]bool{blockedCreatorID: true},
		},
	}

	items, err := svc.filterBlockedFeedContents(context.Background(), viewerID, []models.FeedContent{
		{ContentID: "blocked", CreatorID: blockedCreatorID},
		{ContentID: "allowed", CreatorID: allowedCreatorID},
	})
	if err != nil {
		t.Fatalf("filterBlockedFeedContents returned error: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 visible item, got %d", len(items))
	}
	if items[0].ContentID != "allowed" {
		t.Fatalf("expected allowed item to remain, got %q", items[0].ContentID)
	}
}

func TestFeedServiceFilterBlockedFeedContents_FailsClosedOnResolverError(t *testing.T) {
	viewerID := uuid.New()
	svc := &FeedService{
		userClient: &fakeBlockStatusResolver{
			err: errors.New("user-service unavailable"),
		},
	}

	if _, err := svc.filterBlockedFeedContents(context.Background(), viewerID, []models.FeedContent{{ContentID: "x", CreatorID: uuid.New()}}); err == nil {
		t.Fatal("expected resolver failure to be returned")
	}
}

func TestFeedServiceIsCreatorBlocked_PropagatesResolverError(t *testing.T) {
	svc := &FeedService{
		userClient: &fakeBlockStatusResolver{
			err: errors.New("user-service unavailable"),
		},
	}

	if _, err := svc.isCreatorBlocked(context.Background(), uuid.New(), uuid.New()); err == nil {
		t.Fatal("expected resolver failure to be returned")
	}
}
