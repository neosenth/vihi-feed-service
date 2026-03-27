package consumer

import (
	"context"
	"encoding/json"
	"testing"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
)

type fakeContentScoreRepo struct {
	lastContentID     uuid.UUID
	lastDelta         int
	lastAbsoluteCount int64
}

func (f *fakeContentScoreRepo) IncrementLikeCount(_ context.Context, contentID uuid.UUID, delta int) error {
	f.lastContentID = contentID
	f.lastDelta = delta
	return nil
}

func (f *fakeContentScoreRepo) IncrementViewCount(_ context.Context, contentID uuid.UUID) error {
	f.lastContentID = contentID
	return nil
}

func (f *fakeContentScoreRepo) IncrementCommentCount(_ context.Context, contentID uuid.UUID, delta int) error {
	f.lastContentID = contentID
	f.lastDelta = delta
	return nil
}

func (f *fakeContentScoreRepo) SetCommentCount(_ context.Context, contentID uuid.UUID, count int64) error {
	f.lastContentID = contentID
	f.lastAbsoluteCount = count
	return nil
}

func (f *fakeContentScoreRepo) IncrementShareCount(_ context.Context, contentID uuid.UUID, delta int) error {
	f.lastContentID = contentID
	f.lastDelta = delta
	return nil
}

func (f *fakeContentScoreRepo) IncrementBookmarkCount(_ context.Context, contentID uuid.UUID, delta int) error {
	f.lastContentID = contentID
	f.lastDelta = delta
	return nil
}

func (f *fakeContentScoreRepo) UpsertContentScore(_ context.Context, _ *models.ContentScore) error {
	return nil
}

func (f *fakeContentScoreRepo) DeleteContentProjection(_ context.Context, contentID uuid.UUID) error {
	f.lastContentID = contentID
	return nil
}

func TestHandleCommentEvent_UsesCountDeltaWhenPresent(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	explicitDelta := int64(0)

	payload, err := json.Marshal(map[string]any{
		"content_id":  contentID.String(),
		"count_delta": explicitDelta,
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleCommentEvent(context.Background(), models.EventTypeCommentDeleted, payload); err != nil {
		t.Fatalf("handleCommentEvent returned error: %v", err)
	}

	if repo.lastContentID != contentID {
		t.Fatalf("expected contentID %s, got %s", contentID, repo.lastContentID)
	}
	if repo.lastDelta != 0 {
		t.Fatalf("expected delta 0 from count_delta, got %d", repo.lastDelta)
	}
}

func TestHandleCommentEvent_UsesAuthoritativeCommentCountWhenPresent(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	authoritative := int64(42)

	payload, err := json.Marshal(map[string]any{
		"content_id":    contentID.String(),
		"comment_count": authoritative,
		"count_delta":   int64(-1),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleCommentEvent(context.Background(), models.EventTypeCommentDeleted, payload); err != nil {
		t.Fatalf("handleCommentEvent returned error: %v", err)
	}
	if repo.lastContentID != contentID {
		t.Fatalf("expected contentID %s, got %s", contentID, repo.lastContentID)
	}
	if repo.lastAbsoluteCount != authoritative {
		t.Fatalf("expected authoritative count %d, got %d", authoritative, repo.lastAbsoluteCount)
	}
}

func TestHandleCommentEvent_UsesLegacyDeleteDeltaWhenMissing(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()

	payload, err := json.Marshal(map[string]any{
		"content_id": contentID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleCommentEvent(context.Background(), models.EventTypeCommentDeleted, payload); err != nil {
		t.Fatalf("handleCommentEvent returned error: %v", err)
	}

	if repo.lastContentID != contentID {
		t.Fatalf("expected contentID %s, got %s", contentID, repo.lastContentID)
	}
	if repo.lastDelta != -1 {
		t.Fatalf("expected legacy delete delta -1, got %d", repo.lastDelta)
	}
}

func TestHandleBookmarkEvent_DeleteAppliesNegativeDelta(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()

	payload, err := json.Marshal(map[string]any{
		"content_id": contentID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleBookmarkEvent(context.Background(), models.EventTypeBookmarkDeleted, payload); err != nil {
		t.Fatalf("handleBookmarkEvent returned error: %v", err)
	}

	if repo.lastContentID != contentID {
		t.Fatalf("expected contentID %s, got %s", contentID, repo.lastContentID)
	}
	if repo.lastDelta != -1 {
		t.Fatalf("expected bookmark delete delta -1, got %d", repo.lastDelta)
	}
}
