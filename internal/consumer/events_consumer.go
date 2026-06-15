package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/contentclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

type subjectSubscription struct {
	sub     *nats.Subscription
	subject string
	durable string
}

type contentLifecycleLocationPayload struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

type contentLifecyclePassiveRankGeoPayload struct {
	Latitude    float64 `json:"latitude"`
	Longitude   float64 `json:"longitude"`
	City        string  `json:"city"`
	Country     string  `json:"country"`
	CountryCode string  `json:"country_code"`
}

// contentScoreUpdater is the minimal counter/projection contract needed by the consumer.
type contentScoreUpdater interface {
	IncrementLikeCount(ctx context.Context, contentID uuid.UUID, delta int) error
	IncrementViewCount(ctx context.Context, contentID uuid.UUID) error
	IncrementCommentCount(ctx context.Context, contentID uuid.UUID, delta int) error
	SetCommentCount(ctx context.Context, contentID uuid.UUID, count int64) error
	IncrementShareCount(ctx context.Context, contentID uuid.UUID, delta int) error
	IncrementBookmarkCount(ctx context.Context, contentID uuid.UUID, delta int) error
	SeedContentProjection(ctx context.Context, score *models.ContentScore) (repository.ProjectionSeedOutcome, error)
	DeleteContentProjection(ctx context.Context, contentID uuid.UUID) error
	ApplyEventOnce(ctx context.Context, eventID, eventType string, contentID *uuid.UUID, fn func() error) (bool, error)
}

type feedProjectionStore interface {
	DeleteContentFromFeeds(ctx context.Context, contentID string) error
}

type feedCacheStore interface {
	DeleteFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) error
	DeleteDiscoverHome(ctx context.Context, userID uuid.UUID) error
	DeleteDiscoverSection(ctx context.Context, userID uuid.UUID) error
	InvalidateFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) error
	InvalidateTrending(ctx context.Context, period, region string) error
	InvalidateAllFeedCaches(ctx context.Context) error
}

// discoverySettingsProjStore persists the local gig-radius projection used by
// the new-gig nearby notification lane.
type discoverySettingsProjStore interface {
	Upsert(ctx context.Context, userID uuid.UUID, gigRadiusKm int32, showOnlyNearbyGigs bool, updatedAt time.Time) error
}

// EventsConsumer consumes CloudEvents from JetStream using one pull subscription per subject.
type EventsConsumer struct {
	nc               *nats.Conn
	js               nats.JetStreamContext
	subs             []subjectSubscription
	contentScoreRepo   contentScoreUpdater
	contentClient      *contentclient.Client
	feedRepo           feedProjectionStore
	feedCache          feedCacheStore
	discoverySettings  discoverySettingsProjStore
	cfg                *config.NATSConfig
	stopChan           chan struct{}
	mu                 sync.RWMutex
	stopped            bool
}

// NewEventsConsumer creates a new events consumer with one reader per subject.
func NewEventsConsumer(
	cfg *config.NATSConfig,
	contentScoreRepo *repository.ContentScoreRepository,
	contentClient *contentclient.Client,
	feedRepo *repository.FeedRepository,
	feedCache feedCacheStore,
	discoverySettings discoverySettingsProjStore,
) *EventsConsumer {
	c := &EventsConsumer{
		subs:              make([]subjectSubscription, 0, 4),
		contentScoreRepo:  contentScoreRepo,
		contentClient:     contentClient,
		feedRepo:          feedRepo,
		feedCache:         feedCache,
		discoverySettings: discoverySettings,
		cfg:               cfg,
		stopChan:          make(chan struct{}),
	}
	if len(cfg.Servers) == 0 || strings.TrimSpace(strings.Join(cfg.Servers, ",")) == "" || strings.TrimSpace(cfg.AuthToken) == "" {
		log.Printf("JetStream disabled: NATS_SERVERS/NATS_AUTH_TOKEN not configured")
		return c
	}

	nc, err := nats.Connect(strings.Join(cfg.Servers, ","), nats.Token(cfg.AuthToken), nats.Name("vihi-feed-service-consumer"))
	if err != nil {
		log.Printf("Failed to connect NATS: %v", err)
		return c
	}
	js, err := nc.JetStream()
	if err != nil {
		log.Printf("Failed to create JetStream context: %v", err)
		nc.Close()
		return c
	}
	c.nc = nc
	c.js = js

	subjects := []string{cfg.SubjectEvents, cfg.SubjectVideoLifecycle, cfg.SubjectContentEvents, cfg.SubjectUserEvents}
	for _, subject := range subjects {
		if strings.TrimSpace(subject) == "" {
			continue
		}
		stream, err := streamForSubject(subject)
		if err != nil {
			log.Printf("Skipping subject %s: %v", subject, err)
			continue
		}
		durable := deriveDurableName(cfg.Durable, subject)
		sub, err := js.PullSubscribe(
			subject,
			durable,
			nats.BindStream(stream),
			nats.ManualAck(),
			nats.AckExplicit(),
			nats.AckWait(30*time.Second),
			nats.MaxDeliver(5),
		)
		if err != nil {
			log.Printf("Failed to subscribe subject=%s durable=%s: %v", subject, durable, err)
			continue
		}
		c.subs = append(c.subs, subjectSubscription{sub: sub, subject: subject, durable: durable})
	}

	return c
}

// Start starts one goroutine per subscription.
func (c *EventsConsumer) Start() {
	for _, sub := range c.subs {
		sub := sub
		log.Printf("Starting events consumer for subject: %s durable: %s", sub.subject, sub.durable)
		go c.consumeSubject(sub)
	}
}

// Stop stops all consumers and closes NATS connection.
func (c *EventsConsumer) Stop() error {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.stopped = true
	subs := make([]subjectSubscription, len(c.subs))
	copy(subs, c.subs)
	c.mu.Unlock()

	close(c.stopChan)
	for _, sub := range subs {
		if sub.sub != nil {
			_ = sub.sub.Drain()
		}
	}
	if c.nc != nil {
		c.nc.Close()
	}
	log.Printf("Stopped events consumer")
	return nil
}

func (c *EventsConsumer) consumeSubject(ss subjectSubscription) {
	for {
		select {
		case <-c.stopChan:
			return
		default:
			msgs, err := ss.sub.Fetch(1, nats.MaxWait(2*time.Second))
			if err != nil {
				if err == nats.ErrTimeout {
					continue
				}
				log.Printf("Fetch failed subject=%s durable=%s: %v", ss.subject, ss.durable, err)
				time.Sleep(1 * time.Second)
				continue
			}
			for _, msg := range msgs {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				err := c.handleCloudEvent(ctx, msg.Data)
				cancel()
				if err != nil {
					log.Printf("Error handling cloud event from subject %s: %v", ss.subject, err)
					continue
				}
				if err := msg.Ack(); err != nil {
					log.Printf("Ack failed subject=%s: %v", ss.subject, err)
				}
			}
		}
	}
}

func (c *EventsConsumer) handleCloudEvent(ctx context.Context, payload []byte) error {
	var ce models.CloudEventEnvelope
	if err := json.Unmarshal(payload, &ce); err != nil {
		return err
	}

	switch ce.Type {
	case models.EventTypeLikeCreated, models.EventTypeLikeDeleted:
		return c.handleLikeEvent(ctx, ce.ID, ce.Type, ce.Data)
	case models.EventTypeViewStarted, models.EventTypeViewCompleted, models.EventTypeViewCounted:
		return c.handleViewEvent(ctx, ce.ID, ce.Type, ce.Data)
	case models.EventTypeCommentCreated, models.EventTypeCommentDeleted:
		return c.handleCommentEvent(ctx, ce.ID, ce.Type, ce.Data)
	case models.EventTypeShareCreated, models.EventTypeShareDeleted:
		return c.handleShareEvent(ctx, ce.ID, ce.Type, ce.Data)
	case models.EventTypeBookmarkCreated, models.EventTypeBookmarkDeleted:
		return c.handleBookmarkEvent(ctx, ce.ID, ce.Type, ce.Data)
	case models.EventTypeVideoCreated:
		return c.handleVideoCreatedEvent(ctx, ce.ID, ce.Type, ce.Data)
	case models.EventTypeVideoDeleted:
		return c.handleVideoDeletedEvent(ctx, ce.Data)
	case models.EventTypeUserDiscoverySettingsUpdated:
		return c.handleDiscoverySettingsUpdatedEvent(ctx, ce.Data)
	case "content.updated", "content.published", "content.archived", "content.tombstoned", "content.hero_media_changed", "content.gig_extension_updated":
		return c.handleContentLifecycleEvent(ctx, ce.ID, ce.Type, ce.Data)
	default:
		// Silently ignore unknown events
		return nil
	}
}

func deriveDurableName(base, subject string) string {
	switch subject {
	case "vihi.user.events.v1":
		return base + "-user"
	case "vihi.chat.events.v1":
		return base + "-chat"
	case "vihi.gig.events.v1":
		return base + "-gig"
	default:
		return base
	}
}

func streamForSubject(subject string) (string, error) {
	switch subject {
	case "vihi.interaction.engagement.events.v1":
		return "INTERACTION_EVENTS", nil
	case "vihi.video.lifecycle.events.v1", "vihi.video.processing.events.v1":
		return "VIDEO_EVENTS", nil
	case "vihi.user.events.v1", "vihi.chat.events.v1":
		return "USER_CHAT_EVENTS", nil
	case "vihi.gig.events.v1", "vihi.share.events.v1":
		return "GIG_SHARE_EVENTS", nil
	case "vihi.content.events.v1":
		return "CONTENT_EVENTS", nil
	case "vihi.notification.email.commands.v1", "vihi.notification.sms.commands.v1", "vihi.notification.push.commands.v1":
		return "NOTIFICATION_COMMANDS", nil
	default:
		return "", fmt.Errorf("unknown stream for subject %q", subject)
	}
}

// Individual event handlers

func (c *EventsConsumer) handleLikeEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	var event struct {
		ContentID string `json:"content_id"`
		IsLiked   bool   `json:"is_liked"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	contentID, err := uuid.Parse(event.ContentID)
	if err != nil {
		return err
	}

	delta := 1
	if eventType == models.EventTypeLikeDeleted || !event.IsLiked {
		delta = -1
	}

	_, err = c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
		return c.contentScoreRepo.IncrementLikeCount(ctx, contentID, delta)
	})
	return err
}

func (c *EventsConsumer) handleViewEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	if eventType != models.EventTypeViewCounted {
		return nil
	}
	var event struct {
		ContentID string `json:"content_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	contentID, err := uuid.Parse(event.ContentID)
	if err != nil {
		return err
	}

	_, err = c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
		return c.contentScoreRepo.IncrementViewCount(ctx, contentID)
	})
	return err
}

func (c *EventsConsumer) handleDiscoverySettingsUpdatedEvent(ctx context.Context, data json.RawMessage) error {
	if c.feedCache == nil {
		return nil
	}
	var event struct {
		UserID             string `json:"user_id"`
		GigRadiusKM        int32  `json:"gig_radius_km"`
		ShowOnlyNearbyGigs bool   `json:"show_only_nearby_gigs"`
		UpdatedAt          string `json:"updated_at"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}
	userID, err := uuid.Parse(event.UserID)
	if err != nil {
		return err
	}
	// Persist the gig-radius projection used by the new-gig nearby lane.
	if c.discoverySettings != nil && event.GigRadiusKM > 0 {
		updatedAt, _ := time.Parse(time.RFC3339Nano, event.UpdatedAt)
		if err := c.discoverySettings.Upsert(ctx, userID, event.GigRadiusKM, event.ShowOnlyNearbyGigs, updatedAt); err != nil {
			return err
		}
	}
	if err := c.feedCache.DeleteFeedDiscoverySettings(ctx, userID); err != nil {
		return err
	}
	if err := c.feedCache.DeleteDiscoverHome(ctx, userID); err != nil {
		return err
	}
	if err := c.feedCache.DeleteDiscoverSection(ctx, userID); err != nil {
		return err
	}
	for _, feedType := range []string{models.FeedTypeFYP, models.FeedTypeFollowing} {
		if err := c.feedCache.InvalidateFeed(ctx, userID, feedType, ""); err != nil {
			return err
		}
	}
	return nil
}

func (c *EventsConsumer) handleCommentEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	var event struct {
		ContentID    string `json:"content_id"`
		CommentCount *int64 `json:"comment_count,omitempty"`
		CountDelta   *int64 `json:"count_delta,omitempty"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	contentID, err := uuid.Parse(event.ContentID)
	if err != nil {
		return err
	}

	_, err = c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
		if event.CommentCount != nil {
			return c.contentScoreRepo.SetCommentCount(ctx, contentID, *event.CommentCount)
		}
		delta := 1
		if event.CountDelta != nil {
			delta = int(*event.CountDelta)
		} else if eventType == models.EventTypeCommentDeleted {
			delta = -1
		}
		return c.contentScoreRepo.IncrementCommentCount(ctx, contentID, delta)
	})
	return err
}

func (c *EventsConsumer) handleShareEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	var event struct {
		ContentID string `json:"content_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	contentID, err := uuid.Parse(event.ContentID)
	if err != nil {
		return err
	}

	delta := 1
	if eventType == models.EventTypeShareDeleted {
		delta = -1
	}
	_, err = c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
		return c.contentScoreRepo.IncrementShareCount(ctx, contentID, delta)
	})
	return err
}

func (c *EventsConsumer) handleBookmarkEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	var event struct {
		ContentID string `json:"content_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}
	contentID, err := uuid.Parse(event.ContentID)
	if err != nil {
		return err
	}
	delta := 1
	if eventType == models.EventTypeBookmarkDeleted {
		delta = -1
	}
	_, err = c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
		return c.contentScoreRepo.IncrementBookmarkCount(ctx, contentID, delta)
	})
	return err
}

func (c *EventsConsumer) handleVideoCreatedEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	var event struct {
		HeroMediaAssetID string `json:"video_id"`
		UserID           string `json:"user_id"`
		Timestamp        int64  `json:"timestamp"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	contentID, creatorID, err := c.resolveContentByMediaAssetID(ctx, event.HeroMediaAssetID)
	if err != nil {
		return err
	}

	var outcome repository.ProjectionSeedOutcome
	applied, err := c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
		var seedErr error
		outcome, seedErr = c.contentScoreRepo.SeedContentProjection(ctx, &models.ContentScore{
			ContentID:      contentID,
			CreatorID:      creatorID,
			CreatedAt:      time.Unix(event.Timestamp, 0),
			QualityScore:   0.5,
			EngagementRate: 0,
		})
		return seedErr
	})
	if err != nil {
		return err
	}
	if !applied {
		logLifecycleProjectionSeed(eventType, contentID, eventID, "skipped_duplicate")
		return nil
	}
	logLifecycleProjectionSeed(eventType, contentID, eventID, string(outcome))
	return nil
}

func (c *EventsConsumer) handleVideoDeletedEvent(ctx context.Context, data json.RawMessage) error {
	return nil
}

func (c *EventsConsumer) handleContentLifecycleEvent(ctx context.Context, eventID, eventType string, data json.RawMessage) error {
	var event struct {
		ContentID        string                                 `json:"content_id"`
		CreatorID        string                                 `json:"creator_id"`
		State            string                                 `json:"state"`
		SelectedLocation *contentLifecycleLocationPayload       `json:"selected_location"`
		PassiveRankGeo   *contentLifecyclePassiveRankGeoPayload `json:"passive_rank_geo"`
		UpdatedAtUnixMs  int64                                  `json:"updated_at_unix_ms"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}
	contentID, err := uuid.Parse(event.ContentID)
	if err != nil {
		return err
	}
	switch eventType {
	case "content.archived", "content.tombstoned":
		_, err = c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
			if err := c.feedRepo.DeleteContentFromFeeds(ctx, contentID.String()); err != nil {
				return err
			}
			if err := c.contentScoreRepo.DeleteContentProjection(ctx, contentID); err != nil {
				return err
			}
			if c.feedCache != nil {
				if err := c.feedCache.InvalidateTrending(ctx, "", ""); err != nil {
					log.Printf("Failed to invalidate trending cache on content remove %s: %v", contentID, err)
				}
				if err := c.feedCache.InvalidateAllFeedCaches(ctx); err != nil {
					log.Printf("Failed to invalidate feed caches on content remove %s: %v", contentID, err)
				}
			}
			return nil
		})
		return err
	case "content.published":
		creatorID, err := uuid.Parse(event.CreatorID)
		if err != nil {
			return err
		}
		createdAt := time.Now().UTC()
		if event.UpdatedAtUnixMs > 0 {
			createdAt = time.UnixMilli(event.UpdatedAtUnixMs).UTC()
		}
		var outcome repository.ProjectionSeedOutcome
		applied, err := c.contentScoreRepo.ApplyEventOnce(ctx, eventID, eventType, &contentID, func() error {
			var seedErr error
			score := &models.ContentScore{
				ContentID:      contentID,
				CreatorID:      creatorID,
				CreatedAt:      createdAt,
				QualityScore:   0.5,
				EngagementRate: 0,
			}
			applySelectedLocationToScore(score, event.SelectedLocation)
			applyPassiveRankGeoToScore(score, event.PassiveRankGeo)
			outcome, seedErr = c.contentScoreRepo.SeedContentProjection(ctx, score)
			return seedErr
		})
		if err != nil {
			return err
		}
		if !applied {
			logLifecycleProjectionSeed(eventType, contentID, eventID, "skipped_duplicate")
			return nil
		}
		logLifecycleProjectionSeed(eventType, contentID, eventID, string(outcome))
		return nil
	default:
		return nil
	}
}

func applySelectedLocationToScore(score *models.ContentScore, location *contentLifecycleLocationPayload) {
	if score == nil || location == nil || !validLifecycleCoordinate(location.Latitude, -90, 90) || !validLifecycleCoordinate(location.Longitude, -180, 180) {
		return
	}
	score.Latitude = sql.NullFloat64{Float64: location.Latitude, Valid: true}
	score.Longitude = sql.NullFloat64{Float64: location.Longitude, Valid: true}
}

func applyPassiveRankGeoToScore(score *models.ContentScore, geo *contentLifecyclePassiveRankGeoPayload) {
	if score == nil || geo == nil || !validLifecycleCoordinate(geo.Latitude, -90, 90) || !validLifecycleCoordinate(geo.Longitude, -180, 180) {
		return
	}
	score.PassiveGeoLatitude = sql.NullFloat64{Float64: geo.Latitude, Valid: true}
	score.PassiveGeoLongitude = sql.NullFloat64{Float64: geo.Longitude, Valid: true}
	score.PassiveGeoCity = nullString(geo.City)
	score.PassiveGeoCountry = nullString(geo.Country)
	score.PassiveGeoCountryCode = nullString(geo.CountryCode)
}

func validLifecycleCoordinate(value, minValue, maxValue float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= minValue && value <= maxValue
}

func nullString(value string) sql.NullString {
	value = strings.TrimSpace(value)
	return sql.NullString{String: value, Valid: value != ""}
}

func logLifecycleProjectionSeed(eventType string, contentID uuid.UUID, eventID, outcome string) {
	log.Printf(
		"Feed: lifecycle projection seed event_type=%s content_id=%s event_id=%s outcome=%s",
		eventType,
		contentID,
		eventID,
		outcome,
	)
}

func (c *EventsConsumer) resolveContentByMediaAssetID(ctx context.Context, mediaAssetID string) (uuid.UUID, uuid.UUID, error) {
	if c.contentClient == nil {
		return uuid.Nil, uuid.Nil, fmt.Errorf("content client unavailable")
	}
	items, err := c.contentClient.BatchGetContentsByHeroMediaAssetIDs(ctx, []string{mediaAssetID})
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	content := items[mediaAssetID]
	if content == nil {
		return uuid.Nil, uuid.Nil, fmt.Errorf("content not found for media asset %s", mediaAssetID)
	}
	contentID, err := uuid.Parse(strings.TrimSpace(content.GetContentId()))
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	creatorID, err := uuid.Parse(strings.TrimSpace(content.GetCreatorId()))
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return contentID, creatorID, nil
}
