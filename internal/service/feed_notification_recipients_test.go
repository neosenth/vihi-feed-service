package service

import (
	"testing"

	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
)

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
