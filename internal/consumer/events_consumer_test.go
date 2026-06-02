package consumer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/contentclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	contentv1 "git.xsenth.com/neosenth/vihi-gen-go/content/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/content/v1/contentv1connect"
	"github.com/google/uuid"
)

type fakeContentScoreRepo struct {
	lastContentID     uuid.UUID
	lastDelta         int
	lastAbsoluteCount int64
	eventCalls        map[string]int
	upsertedScores    []*models.ContentScore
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

func (f *fakeContentScoreRepo) SeedContentProjection(_ context.Context, score *models.ContentScore) (repository.ProjectionSeedOutcome, error) {
	f.upsertedScores = append(f.upsertedScores, score)
	return repository.ProjectionSeedInserted, nil
}

func (f *fakeContentScoreRepo) DeleteContentProjection(_ context.Context, contentID uuid.UUID) error {
	f.lastContentID = contentID
	return nil
}

type fakeFeedProjectionStore struct {
	deleted []string
}

func (f *fakeFeedProjectionStore) DeleteContentFromFeeds(_ context.Context, contentID string) error {
	f.deleted = append(f.deleted, contentID)
	return nil
}

type fakeConsumerFeedCache struct {
	deletedSettings []uuid.UUID
	deletedHomes    []uuid.UUID
	deletedSections []uuid.UUID
	invalidations   []string
}

func (f *fakeConsumerFeedCache) DeleteFeedDiscoverySettings(_ context.Context, userID uuid.UUID) error {
	f.deletedSettings = append(f.deletedSettings, userID)
	return nil
}

func (f *fakeConsumerFeedCache) DeleteDiscoverHome(_ context.Context, userID uuid.UUID) error {
	f.deletedHomes = append(f.deletedHomes, userID)
	return nil
}

func (f *fakeConsumerFeedCache) DeleteDiscoverSection(_ context.Context, userID uuid.UUID) error {
	f.deletedSections = append(f.deletedSections, userID)
	return nil
}

func (f *fakeConsumerFeedCache) InvalidateFeed(_ context.Context, userID uuid.UUID, feedType, variant string) error {
	f.invalidations = append(f.invalidations, feedType+":"+variant)
	return nil
}

func (f *fakeConsumerFeedCache) InvalidateTrending(_ context.Context, period, region string) error {
	return nil
}

func (f *fakeConsumerFeedCache) InvalidateAllFeedCaches(_ context.Context) error {
	return nil
}

func (f *fakeContentScoreRepo) ApplyEventOnce(_ context.Context, eventID, _ string, contentID *uuid.UUID, fn func() error) (bool, error) {
	if f.eventCalls == nil {
		f.eventCalls = make(map[string]int)
	}
	if f.eventCalls[eventID] > 0 {
		return false, nil
	}
	f.eventCalls[eventID]++
	if contentID != nil {
		f.lastContentID = *contentID
	}
	if fn != nil {
		if err := fn(); err != nil {
			return false, err
		}
	}
	return true, nil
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

	if err := c.handleCommentEvent(context.Background(), "evt-1", models.EventTypeCommentDeleted, payload); err != nil {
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

	if err := c.handleCommentEvent(context.Background(), "evt-2", models.EventTypeCommentDeleted, payload); err != nil {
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

	if err := c.handleCommentEvent(context.Background(), "evt-3", models.EventTypeCommentDeleted, payload); err != nil {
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

	if err := c.handleBookmarkEvent(context.Background(), "evt-4", models.EventTypeBookmarkDeleted, payload); err != nil {
		t.Fatalf("handleBookmarkEvent returned error: %v", err)
	}

	if repo.lastContentID != contentID {
		t.Fatalf("expected contentID %s, got %s", contentID, repo.lastContentID)
	}
	if repo.lastDelta != -1 {
		t.Fatalf("expected bookmark delete delta -1, got %d", repo.lastDelta)
	}
}

func TestHandleViewEvent_IgnoresStartedAndCompleted(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	payload, err := json.Marshal(map[string]any{"content_id": contentID.String()})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleViewEvent(context.Background(), "evt-start", models.EventTypeViewStarted, payload); err != nil {
		t.Fatalf("handleViewEvent(started) returned error: %v", err)
	}
	if err := c.handleViewEvent(context.Background(), "evt-complete", models.EventTypeViewCompleted, payload); err != nil {
		t.Fatalf("handleViewEvent(completed) returned error: %v", err)
	}
	if repo.lastContentID != uuid.Nil {
		t.Fatalf("expected started/completed not to mutate counters, got content %s", repo.lastContentID)
	}
}

func TestHandleViewEvent_CountsOnlyCountedEventOnce(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	payload, err := json.Marshal(map[string]any{"content_id": contentID.String()})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleViewEvent(context.Background(), "evt-counted", models.EventTypeViewCounted, payload); err != nil {
		t.Fatalf("handleViewEvent(counted) returned error: %v", err)
	}
	if repo.lastContentID != contentID {
		t.Fatalf("expected counted event content %s, got %s", contentID, repo.lastContentID)
	}
	repo.lastContentID = uuid.Nil
	if err := c.handleViewEvent(context.Background(), "evt-counted", models.EventTypeViewCounted, payload); err != nil {
		t.Fatalf("handleViewEvent(duplicate counted) returned error: %v", err)
	}
	if repo.lastContentID != uuid.Nil {
		t.Fatalf("expected duplicate counted event to be ignored, got content %s", repo.lastContentID)
	}
}

func TestHandleContentLifecycleEvent_PublishedUpsertsProjectionOnce(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	creatorID := uuid.New()
	payload, err := json.Marshal(map[string]any{
		"content_id": contentID.String(),
		"creator_id": creatorID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleContentLifecycleEvent(context.Background(), "evt-publish", "content.published", payload); err != nil {
		t.Fatalf("handleContentLifecycleEvent returned error: %v", err)
	}
	if len(repo.upsertedScores) != 1 {
		t.Fatalf("expected one upserted score, got %d", len(repo.upsertedScores))
	}
	if repo.upsertedScores[0].ContentID != contentID {
		t.Fatalf("expected content %s, got %s", contentID, repo.upsertedScores[0].ContentID)
	}
	if err := c.handleContentLifecycleEvent(context.Background(), "evt-publish", "content.published", payload); err != nil {
		t.Fatalf("duplicate published event returned error: %v", err)
	}
	if len(repo.upsertedScores) != 1 {
		t.Fatalf("expected duplicate published event to be ignored, got %d upserts", len(repo.upsertedScores))
	}
}

func TestHandleContentLifecycleEvent_PublishedStoresSelectedLocationProjection(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	creatorID := uuid.New()
	payload, err := json.Marshal(map[string]any{
		"content_id": contentID.String(),
		"creator_id": creatorID.String(),
		"selected_location": map[string]any{
			"latitude":  12.9716,
			"longitude": 77.5946,
		},
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleContentLifecycleEvent(context.Background(), "evt-publish-selected", "content.published", payload); err != nil {
		t.Fatalf("handleContentLifecycleEvent returned error: %v", err)
	}
	if len(repo.upsertedScores) != 1 {
		t.Fatalf("expected one upserted score, got %d", len(repo.upsertedScores))
	}
	score := repo.upsertedScores[0]
	if !score.Latitude.Valid || !score.Longitude.Valid {
		t.Fatalf("expected selected location projection, got %+v", score)
	}
	if score.PassiveGeoLatitude.Valid || score.PassiveGeoLongitude.Valid {
		t.Fatalf("expected passive geo to be empty, got %+v", score)
	}
}

func TestHandleContentLifecycleEvent_PublishedStoresPassiveRankGeoProjection(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	c := &EventsConsumer{contentScoreRepo: repo}
	contentID := uuid.New()
	creatorID := uuid.New()
	payload, err := json.Marshal(map[string]any{
		"content_id": contentID.String(),
		"creator_id": creatorID.String(),
		"passive_rank_geo": map[string]any{
			"latitude":     19.076,
			"longitude":    72.8777,
			"city":         "Mumbai",
			"country":      "India",
			"country_code": "IN",
		},
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleContentLifecycleEvent(context.Background(), "evt-publish-passive", "content.published", payload); err != nil {
		t.Fatalf("handleContentLifecycleEvent returned error: %v", err)
	}
	if len(repo.upsertedScores) != 1 {
		t.Fatalf("expected one upserted score, got %d", len(repo.upsertedScores))
	}
	score := repo.upsertedScores[0]
	if score.Latitude.Valid || score.Longitude.Valid {
		t.Fatalf("expected selected location to be empty, got %+v", score)
	}
	if !score.PassiveGeoLatitude.Valid || !score.PassiveGeoLongitude.Valid {
		t.Fatalf("expected passive rank geo projection, got %+v", score)
	}
	if !score.PassiveGeoCity.Valid || score.PassiveGeoCity.String != "Mumbai" {
		t.Fatalf("expected passive city Mumbai, got %+v", score.PassiveGeoCity)
	}
}

func TestHandleVideoCreatedEvent_SkipsDuplicateEventID(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	contentID := uuid.New()
	creatorID := uuid.New()
	mediaAssetID := uuid.New().String()
	server := httptest.NewServer(newInternalContentMux(
		&fakeInternalContentHandler{
			items: map[string]*contentv1.Content{
				mediaAssetID: {
					ContentId: contentID.String(),
					CreatorId: creatorID.String(),
					HeroMedia: &contentv1.HeroMedia{MediaAssetId: mediaAssetID},
				},
			},
		},
	))
	t.Cleanup(server.Close)

	c := &EventsConsumer{
		contentScoreRepo: repo,
		contentClient:    contentclient.NewClient(server.URL, time.Second),
	}
	payload, err := json.Marshal(map[string]any{
		"video_id":  mediaAssetID,
		"user_id":   creatorID.String(),
		"timestamp": time.Now().Unix(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleVideoCreatedEvent(context.Background(), "evt-video", models.EventTypeVideoCreated, payload); err != nil {
		t.Fatalf("handleVideoCreatedEvent returned error: %v", err)
	}
	if err := c.handleVideoCreatedEvent(context.Background(), "evt-video", models.EventTypeVideoCreated, payload); err != nil {
		t.Fatalf("duplicate video created event returned error: %v", err)
	}
	if len(repo.upsertedScores) != 1 {
		t.Fatalf("expected duplicate video event to be ignored, got %d seeds", len(repo.upsertedScores))
	}
	if repo.upsertedScores[0].ContentID != contentID {
		t.Fatalf("expected content %s, got %s", contentID, repo.upsertedScores[0].ContentID)
	}
}

func TestHandleDiscoverySettingsUpdatedEvent_InvalidatesSettingsAndPersonalizedFeeds(t *testing.T) {
	feedCache := &fakeConsumerFeedCache{}
	c := &EventsConsumer{feedCache: feedCache}
	userID := uuid.New()
	payload, err := json.Marshal(map[string]any{
		"user_id": userID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleDiscoverySettingsUpdatedEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleDiscoverySettingsUpdatedEvent returned error: %v", err)
	}
	if len(feedCache.deletedSettings) != 1 || feedCache.deletedSettings[0] != userID {
		t.Fatalf("expected discovery settings cache invalidation for %s, got %#v", userID, feedCache.deletedSettings)
	}
	if len(feedCache.deletedHomes) != 1 || feedCache.deletedHomes[0] != userID {
		t.Fatalf("expected discover home cache invalidation for %s, got %#v", userID, feedCache.deletedHomes)
	}
	if len(feedCache.deletedSections) != 1 || feedCache.deletedSections[0] != userID {
		t.Fatalf("expected discover section cache invalidation for %s, got %#v", userID, feedCache.deletedSections)
	}
	expected := map[string]bool{
		models.FeedTypeFYP + ":":       true,
		models.FeedTypeFollowing + ":": true,
	}
	if len(feedCache.invalidations) != len(expected) {
		t.Fatalf("expected personalized feed invalidations, got %v", feedCache.invalidations)
	}
	for _, invalidation := range feedCache.invalidations {
		if !expected[invalidation] {
			t.Fatalf("unexpected invalidation %q", invalidation)
		}
	}
}

func TestHandleContentLifecycleEvent_ArchivedDeletesProjection(t *testing.T) {
	repo := &fakeContentScoreRepo{}
	feedRepo := &fakeFeedProjectionStore{}
	c := &EventsConsumer{contentScoreRepo: repo, feedRepo: feedRepo}
	contentID := uuid.New()
	payload, err := json.Marshal(map[string]any{
		"content_id": contentID.String(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := c.handleContentLifecycleEvent(context.Background(), "evt-archive", "content.archived", payload); err != nil {
		t.Fatalf("handleContentLifecycleEvent returned error: %v", err)
	}
	if len(feedRepo.deleted) != 1 || feedRepo.deleted[0] != contentID.String() {
		t.Fatalf("expected feed deletion for %s, got %#v", contentID, feedRepo.deleted)
	}
	if repo.lastContentID != contentID {
		t.Fatalf("expected projection delete for %s, got %s", contentID, repo.lastContentID)
	}
}

type fakeInternalContentHandler struct {
	contentv1connect.UnimplementedInternalContentServiceHandler
	items map[string]*contentv1.Content
}

func (h *fakeInternalContentHandler) BatchGetContentsByHeroMediaAssetIds(
	context.Context,
	*connect.Request[contentv1.BatchGetContentsByHeroMediaAssetIdsRequest],
) (*connect.Response[contentv1.BatchGetContentsByHeroMediaAssetIdsResponse], error) {
	items := make([]*contentv1.Content, 0, len(h.items))
	for _, item := range h.items {
		items = append(items, item)
	}
	return connect.NewResponse(&contentv1.BatchGetContentsByHeroMediaAssetIdsResponse{
		Items: items,
	}), nil
}

func newInternalContentMux(handler contentv1connect.InternalContentServiceHandler) http.Handler {
	path, serviceHandler := contentv1connect.NewInternalContentServiceHandler(handler)
	mux := http.NewServeMux()
	mux.Handle(path, serviceHandler)
	mux.Handle("/", serviceHandler)
	return mux
}
