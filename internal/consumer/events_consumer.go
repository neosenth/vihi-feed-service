package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

// EventsConsumer consumes standardized CloudEvents from Kafka
type EventsConsumer struct {
	reader         *kafka.Reader
	videoScoreRepo *repository.VideoScoreRepository
	feedRepo       *repository.FeedRepository
	cfg            *config.KafkaConfig
}

// NewEventsConsumer creates a new events consumer
func NewEventsConsumer(
	cfg *config.KafkaConfig,
	videoScoreRepo *repository.VideoScoreRepository,
	feedRepo *repository.FeedRepository,
) *EventsConsumer {
	// Dialer tuned for K8s/Cilium: keepalives avoid idle connection drops
	dialer := &kafka.Dialer{
		ClientID:  "vihi-feed-service-consumer",
		Timeout:   30 * time.Second,
		KeepAlive: 10 * time.Second,
		DualStack: true,
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     cfg.ConsumerGroup,
		GroupTopics: []string{cfg.TopicEvents, cfg.TopicVideoLifecycle},
		Dialer:      dialer,

		// Below Cilium/L4 idle timeout to keep connection active
		MaxWait: 500 * time.Millisecond,
		// Fetch as soon as data is available when topics are quiet
		MinBytes: 1,
		MaxBytes: 10e6, // 10MB

		SessionTimeout:    30 * time.Second,
		RebalanceTimeout:  30 * time.Second,
		HeartbeatInterval: 3 * time.Second,

		ReadBatchTimeout: 10 * time.Second,
		CommitInterval:   1 * time.Second,
	})

	return &EventsConsumer{
		reader:         reader,
		videoScoreRepo: videoScoreRepo,
		feedRepo:       feedRepo,
		cfg:            cfg,
	}
}

// Start starts consuming messages
func (c *EventsConsumer) Start(ctx context.Context) {
	log.Printf("Starting unified events consumer for topics: %s, %s", c.cfg.TopicEvents, c.cfg.TopicVideoLifecycle)

	for {
		select {
		case <-ctx.Done():
			log.Printf("Stopping events consumer")
			return
		default:
		}

		// Keep under common L4/idle timeouts (e.g. 15s); poll often when idle
		fetchCtx, cancelFetch := context.WithTimeout(ctx, 3*time.Second)
		msg, err := c.reader.FetchMessage(fetchCtx)
		cancelFetch()

		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			if errors.Is(err, io.EOF) {
				log.Printf("Kafka connection closed, reconnecting: %v", err)
				time.Sleep(1 * time.Second)
				continue
			}
			log.Printf("Error fetching message: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		if err := c.handleCloudEvent(ctx, msg); err != nil {
			log.Printf("Error handling cloud event: %v", err)
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("Error committing message: %v", err)
		}
	}
}

// Stop stops the consumer
func (c *EventsConsumer) Stop() error {
	return c.reader.Close()
}

func (c *EventsConsumer) handleCloudEvent(ctx context.Context, msg kafka.Message) error {
	var ce models.CloudEventEnvelope
	if err := json.Unmarshal(msg.Value, &ce); err != nil {
		return err
	}

	switch ce.Type {
	case models.EventTypeLikeCreated, models.EventTypeLikeDeleted:
		return c.handleLikeEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeViewStarted, models.EventTypeViewCompleted:
		return c.handleViewEvent(ctx, ce.Data)
	case models.EventTypeCommentCreated, models.EventTypeCommentDeleted:
		return c.handleCommentEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeShareCreated:
		return c.handleShareEvent(ctx, ce.Data)
	case models.EventTypeVideoCreated:
		return c.handleVideoCreatedEvent(ctx, ce.Data)
	default:
		// Silently ignore unknown events
		return nil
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
	if eventType == models.EventTypeCommentDeleted {
		delta = -1
	}

	return c.videoScoreRepo.IncrementCommentCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleShareEvent(ctx context.Context, data json.RawMessage) error {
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

	return c.videoScoreRepo.IncrementShareCount(ctx, videoID)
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
