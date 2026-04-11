package service

import (
	"context"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"github.com/google/uuid"
)

func TestIsNotificationRecipientEligible_SuppressesOnsiteGigWithoutFreshLocation(t *testing.T) {
	viewerID := uuid.New()
	creatorID := uuid.New()
	cache := &fakeFeedCache{
		settings: &models.FeedDiscoverySettings{
			ShowOnlyNearbyGigs: true,
			GigRadiusKm:        25,
		},
	}
	svc := &FeedService{
		cache:      cache,
		userClient: &fakeBlockStatusResolver{blocked: map[uuid.UUID]bool{}},
		now: func() time.Time {
			return time.Date(2026, 4, 12, 12, 0, 0, 0, time.UTC)
		},
	}

	allowed, err := svc.isNotificationRecipientEligible(context.Background(), viewerID, models.FeedContent{
		ContentID: "content-1",
		CreatorID: creatorID,
		Location:  &models.Location{Latitude: 28.61, Longitude: 77.20},
		GigSummary: &models.GigSummary{
			GigType: gigTypeOnsite,
		},
	})
	if err != nil {
		t.Fatalf("isNotificationRecipientEligible returned error: %v", err)
	}
	if allowed {
		t.Fatal("expected onsite gig to be suppressed without fresh viewer location")
	}
}

func TestIsNotificationRecipientEligible_RespectsRadiusForOnsiteGig(t *testing.T) {
	now := time.Date(2026, 4, 12, 12, 0, 0, 0, time.UTC)
	viewerID := uuid.New()
	creatorID := uuid.New()
	cache := &fakeFeedCache{
		location: &models.Location{
			Latitude:  12.9716,
			Longitude: 77.5946,
			UpdatedAt: now.Add(-10 * time.Minute),
		},
		settings: &models.FeedDiscoverySettings{
			ShowOnlyNearbyGigs: true,
			GigRadiusKm:        10,
		},
	}
	svc := &FeedService{
		cache:      cache,
		userClient: &fakeBlockStatusResolver{blocked: map[uuid.UUID]bool{}},
		now: func() time.Time {
			return now
		},
	}

	allowed, err := svc.isNotificationRecipientEligible(context.Background(), viewerID, models.FeedContent{
		ContentID: "content-1",
		CreatorID: creatorID,
		Location:  &models.Location{Latitude: 28.61, Longitude: 77.20},
		GigSummary: &models.GigSummary{
			GigType: gigTypeOnsite,
		},
	})
	if err != nil {
		t.Fatalf("isNotificationRecipientEligible returned error: %v", err)
	}
	if allowed {
		t.Fatal("expected far onsite gig to be filtered by radius")
	}
}

func TestIsNotificationRecipientEligible_AllowsRemoteGigWithoutLocation(t *testing.T) {
	viewerID := uuid.New()
	creatorID := uuid.New()
	cache := &fakeFeedCache{
		settings: &models.FeedDiscoverySettings{
			ShowOnlyNearbyGigs: true,
			GigRadiusKm:        25,
		},
	}
	svc := &FeedService{
		cache:      cache,
		userClient: &fakeBlockStatusResolver{blocked: map[uuid.UUID]bool{}},
		now: func() time.Time {
			return time.Date(2026, 4, 12, 12, 0, 0, 0, time.UTC)
		},
	}

	allowed, err := svc.isNotificationRecipientEligible(context.Background(), viewerID, models.FeedContent{
		ContentID: "content-1",
		CreatorID: creatorID,
		GigSummary: &models.GigSummary{
			GigType: gigTypeRemote,
		},
	})
	if err != nil {
		t.Fatalf("isNotificationRecipientEligible returned error: %v", err)
	}
	if !allowed {
		t.Fatal("expected remote gig to bypass hard radius filtering")
	}
}

func TestAppendLaneRecipients_PreservesFollowingOverInterest(t *testing.T) {
	following := &feedv1.NotificationRecipient{
		UserId: "user-1",
		Score:  0.91,
		Lane:   feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_FOLLOWING,
	}
	selected := map[string]*feedv1.NotificationRecipient{
		following.GetUserId(): following,
	}

	out := appendLaneRecipients([]*feedv1.NotificationRecipient{following}, selected, []*feedv1.NotificationRecipient{
		{
			UserId: "user-1",
			Score:  0.99,
			Lane:   feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_INTEREST,
		},
		{
			UserId: "user-2",
			Score:  0.77,
			Lane:   feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_INTEREST,
		},
	}, false)

	if len(out) != 2 {
		t.Fatalf("expected 2 unique recipients, got %d", len(out))
	}
	if out[0].GetLane() != feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_FOLLOWING {
		t.Fatalf("expected first lane to remain FOLLOWING, got %v", out[0].GetLane())
	}
	if out[1].GetUserId() != "user-2" {
		t.Fatalf("expected interest recipient to be appended, got %q", out[1].GetUserId())
	}
}
