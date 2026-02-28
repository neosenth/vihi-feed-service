package consumer

import (
	"context"
	"encoding/json"
	"testing"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
)

type fakeVideoScoreRepo struct {
	lastVideoID       uuid.UUID
	lastDelta         int
	lastAbsoluteCount int64
}

func (f *fakeVideoScoreRepo) IncrementLikeCount(_ context.Context, videoID uuid.UUID, delta int) error {
	f.lastVideoID = videoID
	f.lastDelta = delta
	return nil
}

func (f *fakeVideoScoreRepo) IncrementViewCount(_ context.Context, videoID uuid.UUID) error {
	f.lastVideoID = videoID
	return nil
}

func (f *fakeVideoScoreRepo) IncrementCommentCount(_ context.Context, videoID uuid.UUID, delta int) error {
	f.lastVideoID = videoID
	f.lastDelta = delta
	return nil
}

func (f *fakeVideoScoreRepo) SetCommentCount(_ context.Context, videoID uuid.UUID, count int64) error {
	f.lastVideoID = videoID
	f.lastAbsoluteCount = count
	return nil
}

func (f *fakeVideoScoreRepo) IncrementShareCount(_ context.Context, videoID uuid.UUID, delta int) error {
	f.lastVideoID = videoID
	f.lastDelta = delta
	return nil
}

func (f *fakeVideoScoreRepo) IncrementBookmarkCount(_ context.Context, videoID uuid.UUID, delta int) error {
	f.lastVideoID = videoID
	f.lastDelta = delta
	return nil
}

func (f *fakeVideoScoreRepo) UpsertVideoScore(_ context.Context, _ *models.VideoScore) error {
	return nil
}

func (f *fakeVideoScoreRepo) DeleteVideoProjection(_ context.Context, videoID uuid.UUID) error {
	f.lastVideoID = videoID
	return nil
}

func TestHandleCommentEvent_UsesCountDeltaWhenPresent(t *testing.T) {
	repo := &fakeVideoScoreRepo{}
	c := &EventsConsumer{videoScoreRepo: repo}
	videoID := uuid.New()
	explicitDelta := int64(0)

	payload, err := json.Marshal(map[string]any{
		"video_id":    videoID.String(),
		"count_delta": explicitDelta,
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleCommentEvent(context.Background(), models.EventTypeCommentDeleted, payload); err != nil {
		t.Fatalf("handleCommentEvent returned error: %v", err)
	}

	if repo.lastVideoID != videoID {
		t.Fatalf("expected videoID %s, got %s", videoID, repo.lastVideoID)
	}
	if repo.lastDelta != 0 {
		t.Fatalf("expected delta 0 from count_delta, got %d", repo.lastDelta)
	}
}

func TestHandleCommentEvent_UsesAuthoritativeCommentCountWhenPresent(t *testing.T) {
	repo := &fakeVideoScoreRepo{}
	c := &EventsConsumer{videoScoreRepo: repo}
	videoID := uuid.New()
	authoritative := int64(42)

	payload, err := json.Marshal(map[string]any{
		"video_id":      videoID.String(),
		"comment_count": authoritative,
		"count_delta":   int64(-1),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleCommentEvent(context.Background(), models.EventTypeCommentDeleted, payload); err != nil {
		t.Fatalf("handleCommentEvent returned error: %v", err)
	}
	if repo.lastVideoID != videoID {
		t.Fatalf("expected videoID %s, got %s", videoID, repo.lastVideoID)
	}
	if repo.lastAbsoluteCount != authoritative {
		t.Fatalf("expected authoritative count %d, got %d", authoritative, repo.lastAbsoluteCount)
	}
}

func TestHandleCommentEvent_UsesLegacyDeleteDeltaWhenMissing(t *testing.T) {
	repo := &fakeVideoScoreRepo{}
	c := &EventsConsumer{videoScoreRepo: repo}
	videoID := uuid.New()

	payload, err := json.Marshal(map[string]any{
		"video_id": videoID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleCommentEvent(context.Background(), models.EventTypeCommentDeleted, payload); err != nil {
		t.Fatalf("handleCommentEvent returned error: %v", err)
	}

	if repo.lastVideoID != videoID {
		t.Fatalf("expected videoID %s, got %s", videoID, repo.lastVideoID)
	}
	if repo.lastDelta != -1 {
		t.Fatalf("expected legacy delete delta -1, got %d", repo.lastDelta)
	}
}

func TestHandleBookmarkEvent_DeleteAppliesNegativeDelta(t *testing.T) {
	repo := &fakeVideoScoreRepo{}
	c := &EventsConsumer{videoScoreRepo: repo}
	videoID := uuid.New()

	payload, err := json.Marshal(map[string]any{
		"video_id": videoID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleBookmarkEvent(context.Background(), models.EventTypeBookmarkDeleted, payload); err != nil {
		t.Fatalf("handleBookmarkEvent returned error: %v", err)
	}

	if repo.lastVideoID != videoID {
		t.Fatalf("expected videoID %s, got %s", videoID, repo.lastVideoID)
	}
	if repo.lastDelta != -1 {
		t.Fatalf("expected bookmark delete delta -1, got %d", repo.lastDelta)
	}
}
