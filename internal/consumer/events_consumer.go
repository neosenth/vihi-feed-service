package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/cache"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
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

// videoScoreUpdater is the minimal counter/projection contract needed by the consumer.
type videoScoreUpdater interface {
	IncrementLikeCount(ctx context.Context, videoID uuid.UUID, delta int) error
	IncrementViewCount(ctx context.Context, videoID uuid.UUID) error
	IncrementCommentCount(ctx context.Context, videoID uuid.UUID, delta int) error
	SetCommentCount(ctx context.Context, videoID uuid.UUID, count int64) error
	IncrementShareCount(ctx context.Context, videoID uuid.UUID, delta int) error
	IncrementBookmarkCount(ctx context.Context, videoID uuid.UUID, delta int) error
	UpsertVideoScore(ctx context.Context, score *models.VideoScore) error
	DeleteVideoProjection(ctx context.Context, videoID uuid.UUID) error
}

// EventsConsumer consumes CloudEvents from JetStream using one pull subscription per subject.
type EventsConsumer struct {
	nc             *nats.Conn
	js             nats.JetStreamContext
	subs           []subjectSubscription
	videoScoreRepo videoScoreUpdater
	feedRepo       *repository.FeedRepository
	feedCache      *cache.FeedCache
	cfg            *config.NATSConfig
	stopChan       chan struct{}
	mu             sync.RWMutex
	stopped        bool
}

// NewEventsConsumer creates a new events consumer with one reader per subject.
func NewEventsConsumer(
	cfg *config.NATSConfig,
	videoScoreRepo *repository.VideoScoreRepository,
	feedRepo *repository.FeedRepository,
	feedCache *cache.FeedCache,
) *EventsConsumer {
	c := &EventsConsumer{
		subs:           make([]subjectSubscription, 0, 2),
		videoScoreRepo: videoScoreRepo,
		feedRepo:       feedRepo,
		feedCache:      feedCache,
		cfg:            cfg,
		stopChan:       make(chan struct{}),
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

	subjects := []string{cfg.SubjectEvents, cfg.SubjectVideoLifecycle}
	for _, subject := range subjects {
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
		return c.handleLikeEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeViewStarted, models.EventTypeViewCompleted:
		return c.handleViewEvent(ctx, ce.Data)
	case models.EventTypeCommentCreated, models.EventTypeCommentDeleted:
		return c.handleCommentEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeShareCreated, models.EventTypeShareDeleted:
		return c.handleShareEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeBookmarkCreated, models.EventTypeBookmarkDeleted:
		return c.handleBookmarkEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeVideoCreated:
		return c.handleVideoCreatedEvent(ctx, ce.Data)
	case models.EventTypeVideoDeleted:
		return c.handleVideoDeletedEvent(ctx, ce.Data)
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
	case "vihi.job.events.v1":
		return base + "-job"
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
	case "vihi.job.events.v1", "vihi.share.events.v1":
		return "JOB_SHARE_EVENTS", nil
	case "vihi.notification.email.commands.v1", "vihi.notification.sms.commands.v1", "vihi.notification.push.commands.v1":
		return "NOTIFICATION_COMMANDS", nil
	default:
		return "", fmt.Errorf("unknown stream for subject %q", subject)
	}
}

// Individual event handlers

func (c *EventsConsumer) handleLikeEvent(ctx context.Context, eventType string, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
		IsLiked bool   `json:"is_liked"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	delta := 1
	if eventType == models.EventTypeLikeDeleted || !event.IsLiked {
		delta = -1
	}

	return c.videoScoreRepo.IncrementLikeCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleViewEvent(ctx context.Context, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	return c.videoScoreRepo.IncrementViewCount(ctx, videoID)
}

func (c *EventsConsumer) handleCommentEvent(ctx context.Context, eventType string, data json.RawMessage) error {
	var event struct {
		VideoID      string `json:"video_id"`
		CommentCount *int64 `json:"comment_count,omitempty"`
		CountDelta   *int64 `json:"count_delta,omitempty"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	if event.CommentCount != nil {
		return c.videoScoreRepo.SetCommentCount(ctx, videoID, *event.CommentCount)
	}
	delta := 1
	if event.CountDelta != nil {
		delta = int(*event.CountDelta)
	} else if eventType == models.EventTypeCommentDeleted {
		delta = -1
	}
	return c.videoScoreRepo.IncrementCommentCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleShareEvent(ctx context.Context, eventType string, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	delta := 1
	if eventType == models.EventTypeShareDeleted {
		delta = -1
	}
	return c.videoScoreRepo.IncrementShareCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleBookmarkEvent(ctx context.Context, eventType string, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}
	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}
	delta := 1
	if eventType == models.EventTypeBookmarkDeleted {
		delta = -1
	}
	return c.videoScoreRepo.IncrementBookmarkCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleVideoCreatedEvent(ctx context.Context, data json.RawMessage) error {
	var event struct {
		VideoID   string `json:"video_id"`
		UserID    string `json:"user_id"`
		Timestamp int64  `json:"timestamp"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	creatorID, err := uuid.Parse(event.UserID)
	if err != nil {
		return err
	}

	// Create initial score record with metadata
	score := &models.VideoScore{
		VideoID:   videoID,
		CreatorID: creatorID,
		CreatedAt: time.Unix(event.Timestamp, 0),
		// Initialize counters
		ViewCount:     0,
		LikeCount:     0,
		CommentCount:  0,
		ShareCount:    0,
		BookmarkCount: 0,
		// Default quality score
		QualityScore: 0.5,
	}

	return c.videoScoreRepo.UpsertVideoScore(ctx, score)
}

func (c *EventsConsumer) handleVideoDeletedEvent(ctx context.Context, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}
	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}
	if err := c.feedRepo.DeleteVideoFromFeeds(ctx, videoID); err != nil {
		return err
	}
	if err := c.videoScoreRepo.DeleteVideoProjection(ctx, videoID); err != nil {
		return err
	}
	if c.feedCache != nil {
		if err := c.feedCache.InvalidateTrending(ctx, "", ""); err != nil {
			log.Printf("Failed to invalidate trending cache on video delete %s: %v", videoID, err)
		}
		if err := c.feedCache.InvalidateAllFeedCaches(ctx); err != nil {
			log.Printf("Failed to invalidate feed caches on video delete %s: %v", videoID, err)
		}
	}
	return nil
}
